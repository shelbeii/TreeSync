import { Navigate, NavigationContext, navigationHash, readNavigation } from './utils/navigation'
import React, { Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  BookOpen,
  Copy,
  Cpu,
  Database,
  Download,
  FileClock,
  GitBranch,
  KeyRound,
  LayoutGrid,
  LogOut,
  Menu,
  Network,
  Pin,
  PinOff,
  RefreshCw,
  Rocket,
  Search,
  Server,
  ShieldCheck,
  Sliders,
  Users,
  X,
} from 'lucide-react'
import {
  api,
  AuthStatus,
  clearConsoleToken,
  ClusterOverview,
  ClusterRuntimeInfo,
  ConsoleUser,
  getApiBase,
  getDocsUrl,
  getImplDocsUrl,
  getOnboardingDocsUrl,
  setOnMustChangePassword,
  setOnUnauthorized,
  UserRole,
} from './api/client'
import { OverviewPage } from './pages/OverviewPage'
import { LoginPage } from './pages/LoginPage'
import { ChangePasswordPage } from './pages/ChangePasswordPage'
import { ToastType } from './utils/labels'
import { LoadingBanner, TopProgressBar } from './components/Loading'
import { acquireBodyScrollLock, ConfirmDialog, hasActiveModalOverlay, Modal } from './components/Modal'
import { HoverTip } from './components/HoverTip'
import { LiquidListIndicator } from './components/LiquidListIndicator'
import { ChangePasswordModal } from './components/ChangePasswordModal'

const loadNodesPage = () => import('./pages/NodesPage').then((m) => ({ default: m.NodesPage }))
const loadRulesPage = () => import('./pages/RulesPage').then((m) => ({ default: m.RulesPage }))
const loadWorkbenchPage = () => import('./pages/WorkbenchPage').then((m) => ({ default: m.WorkbenchPage }))
const loadConflictsPage = () => import('./pages/ConflictsPage').then((m) => ({ default: m.ConflictsPage }))
const loadReconcilePage = () => import('./pages/ReconcilePage').then((m) => ({ default: m.ReconcilePage }))
const loadEventsDLQPage = () => import('./pages/EventsDLQPage').then((m) => ({ default: m.EventsDLQPage }))
const loadUsersPage = () => import('./pages/UsersPage').then((m) => ({ default: m.UsersPage }))

const NodesPage = React.lazy(loadNodesPage)
const RulesPage = React.lazy(loadRulesPage)
const WorkbenchPage = React.lazy(loadWorkbenchPage)
const ConflictsPage = React.lazy(loadConflictsPage)
const ReconcilePage = React.lazy(loadReconcilePage)
const EventsDLQPage = React.lazy(loadEventsDLQPage)
const UsersPage = React.lazy(loadUsersPage)

export type TabKey = 'overview' | 'nodes' | 'rules' | 'workbench' | 'conflicts' | 'reconcile' | 'events' | 'users'

const TAB_PREFETCHERS: Partial<Record<TabKey, () => Promise<unknown>>> = {
  nodes: loadNodesPage,
  rules: loadRulesPage,
  workbench: loadWorkbenchPage,
  conflicts: loadConflictsPage,
  reconcile: loadReconcilePage,
  events: loadEventsDLQPage,
  users: loadUsersPage,
}

function prefetchTab(key: TabKey) {
  TAB_PREFETCHERS[key]?.().catch(() => {})
}

const VALID_TABS: TabKey[] = ['overview', 'nodes', 'rules', 'workbench', 'conflicts', 'reconcile', 'events', 'users']

const BASE_NAV_ITEMS: { key: TabKey; label: string; icon: React.ReactNode; adminOnly?: boolean }[] = [
  { key: 'overview', label: '拓扑与监控大屏', icon: <Network size={15} /> },
  { key: 'nodes', label: '节点与网络配置', icon: <Server size={15} /> },
  { key: 'rules', label: '同步规则与整库管理', icon: <Sliders size={15} /> },
  { key: 'workbench', label: '多节点数据工作台', icon: <Database size={15} /> },
  { key: 'conflicts', label: '冲突仲裁中心', icon: <AlertTriangle size={15} /> },
  { key: 'reconcile', label: '一致性对账与修复', icon: <ShieldCheck size={15} /> },
  { key: 'events', label: '同步流水与异常队列', icon: <FileClock size={15} /> },
  { key: 'users', label: '用户与权限管理', icon: <Users size={15} />, adminOnly: true },
]

function roleDisplayLabel(role?: UserRole | ''): string {
  switch (role) {
    case 'admin':
      return '系统管理员'
    case 'operator':
      return '运维操作员'
    case 'viewer':
      return '只读观察员'
    default:
      return '已认证'
  }
}

function inferToastType(msg: string): ToastType {
  if (/失败|错误|无法|异常|阻断/.test(msg)) return 'error'
  if (/漂移|离线|未响应|警告|暂停|忽略/.test(msg)) return 'warning'
  if (/完成|成功|通过|已保存|已更新|已挂载|已同步|已收敛|已移除|已删除|已恢复|已启用|已停用|已清理|已发现|一致|已解锁|已重置|已创建/.test(msg)) {
    return 'success'
  }
  return 'info'
}

function readLocation(): { tab: TabKey; context: NavigationContext } {
  const route = readNavigation(typeof window === 'undefined' ? '' : window.location.hash)
  const tab = VALID_TABS.find((value) => value === route.tab)
  return tab ? { tab, context: route.context } : { tab: 'overview', context: {} }
}

export default function App() {
  const [{ tab, context }, setLocation] = useState(readLocation)
  const pageKey = navigationHash(tab, context)
  const pageKeyRef = useRef(pageKey)
  pageKeyRef.current = pageKey
  const [overview, setOverview] = useState<ClusterOverview | null>(null)
  const [runtime, setRuntime] = useState<ClusterRuntimeInfo | null>(null)
  const [initialLoading, setInitialLoading] = useState(true)
  const [apiError, setApiError] = useState<string | null>(null)
  const [syncing, setSyncing] = useState(false)
  const [autoRefresh, setAutoRefresh] = useState(true)
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false)
  const [topbarToolsOpen, setTopbarToolsOpen] = useState(false)
  const [sidebarPinned, setSidebarPinned] = useState(false)
  const [sidebarDockExpanded, setSidebarDockExpanded] = useState(false)
  const [sidebarDockClosing, setSidebarDockClosing] = useState(false)
  const [toast, setToast] = useState<{ msg: string; type: ToastType } | null>(null)
  const topbarToolsRef = useRef<HTMLDivElement | null>(null)
  const topbarToolsToggleRef = useRef<HTMLButtonElement | null>(null)
  const sidebarPanelRef = useRef<HTMLElement | null>(null)
  const sidebarLauncherRef = useRef<HTMLButtonElement | null>(null)
  const mobileMenuBtnRef = useRef<HTMLButtonElement | null>(null)
  const hasUnsavedOverviewRef = useRef(false)
  const [pendingNav, setPendingNav] = useState<{ tab: TabKey; ctx: NavigationContext } | null>(null)

  const dockExpandTimerRef = useRef<number>(0)
  const dockCollapseTimerRef = useRef<number>(0)
  const dockMotionTimerRef = useRef<number>(0)
  const dockHoverExpandedAtRef = useRef<number>(0)
  const sidebarPinnedRef = useRef(false)
  const sidebarExpandedRef = useRef(false)
  const sidebarClosingRef = useRef(false)

  sidebarPinnedRef.current = sidebarPinned
  sidebarExpandedRef.current = sidebarDockExpanded
  sidebarClosingRef.current = sidebarDockClosing

  const DOCK_MOTION_MS = 620

  const clearSidebarDockTimers = useCallback(() => {
    window.clearTimeout(dockExpandTimerRef.current)
    window.clearTimeout(dockCollapseTimerRef.current)
    window.clearTimeout(dockMotionTimerRef.current)
    dockExpandTimerRef.current = 0
    dockCollapseTimerRef.current = 0
    dockMotionTimerRef.current = 0
  }, [])

  const expandSidebarDock = useCallback(() => {
    clearSidebarDockTimers()
    setSidebarDockClosing(false)
    setSidebarDockExpanded(true)
  }, [clearSidebarDockTimers])

  const collapseSidebarDockNow = useCallback(() => {
    clearSidebarDockTimers()
    if (!sidebarExpandedRef.current) return
    setSidebarDockExpanded(false)
    setSidebarDockClosing(true)
    dockMotionTimerRef.current = window.setTimeout(() => {
      dockMotionTimerRef.current = 0
      setSidebarDockClosing(false)
    }, DOCK_MOTION_MS)
  }, [clearSidebarDockTimers])

  const scheduleSidebarDockExpand = useCallback(() => {
    window.clearTimeout(dockCollapseTimerRef.current)
    dockCollapseTimerRef.current = 0
    if (sidebarExpandedRef.current || dockExpandTimerRef.current) return
    dockExpandTimerRef.current = window.setTimeout(() => {
      dockExpandTimerRef.current = 0
      dockHoverExpandedAtRef.current = performance.now()
      setSidebarDockClosing(false)
      setSidebarDockExpanded(true)
    }, 90)
  }, [])

  const cancelSidebarDockExpand = useCallback(() => {
    window.clearTimeout(dockExpandTimerRef.current)
    dockExpandTimerRef.current = 0
  }, [])

  const cancelSidebarDockCollapse = useCallback(() => {
    window.clearTimeout(dockCollapseTimerRef.current)
    dockCollapseTimerRef.current = 0
    if (sidebarClosingRef.current) {
      window.clearTimeout(dockMotionTimerRef.current)
      dockMotionTimerRef.current = 0
      setSidebarDockClosing(false)
      setSidebarDockExpanded(true)
    }
  }, [])

  const scheduleSidebarDockCollapse = useCallback(() => {
    if (sidebarPinnedRef.current) return
    cancelSidebarDockExpand()
    window.clearTimeout(dockCollapseTimerRef.current)
    dockCollapseTimerRef.current = 0
    if (!sidebarExpandedRef.current) return
    dockCollapseTimerRef.current = window.setTimeout(() => {
      dockCollapseTimerRef.current = 0
      if (sidebarPinnedRef.current) return
      setSidebarDockExpanded(false)
      setSidebarDockClosing(true)
      dockMotionTimerRef.current = window.setTimeout(() => {
        dockMotionTimerRef.current = 0
        setSidebarDockClosing(false)
      }, DOCK_MOTION_MS)
    }, 160)
  }, [cancelSidebarDockExpand])

  const isSidebarLauncherHit = (event: React.PointerEvent<HTMLButtonElement> | React.MouseEvent<HTMLButtonElement>) => {
    const rect = event.currentTarget.getBoundingClientRect()
    if (!rect.width || !rect.height) return false
    const radius = Math.min(rect.width, rect.height) / 2 - 1
    const dx = event.clientX - (rect.left + rect.width / 2)
    const dy = event.clientY - (rect.top + rect.height / 2)
    return dx * dx + dy * dy <= radius * radius
  }

  const onSidebarLauncherPointerMove = (event: React.PointerEvent<HTMLButtonElement>) => {
    if (event.pointerType === 'touch') return
    if (isSidebarLauncherHit(event)) scheduleSidebarDockExpand()
    else cancelSidebarDockExpand()
  }

  const onSidebarLauncherClick = (event: React.MouseEvent<HTMLButtonElement>) => {
    const viaKeyboard = event.detail === 0
    if (viaKeyboard || isSidebarLauncherHit(event)) {
      expandSidebarDock()
      if (viaKeyboard) {
        // Move focus into the expanded sidebar before .sidebar-dock-launcher transitions to visibility:hidden
        // (prevents browser dropping focus to document.body -> onBlur auto-collapsing the dock 160ms later!).
        window.requestAnimationFrame(() => {
          const panel = sidebarPanelRef.current
          if (!panel) return
          const target = panel.querySelector<HTMLElement>('.nav-item.active, .nav-item, button:not([disabled])')
          ;(target || panel).focus({ preventScroll: true })
        })
      }
    }
  }

  const toggleSidebarPin = useCallback(() => {
    const next = !sidebarPinnedRef.current
    sidebarPinnedRef.current = next
    setSidebarPinned(next)
    clearSidebarDockTimers()
    if (next) {
      setSidebarDockClosing(false)
      setSidebarDockExpanded(true)
    } else {
      setSidebarDockExpanded(false)
      setSidebarDockClosing(true)
      dockMotionTimerRef.current = window.setTimeout(() => {
        dockMotionTimerRef.current = 0
        setSidebarDockClosing(false)
      }, DOCK_MOTION_MS)
      window.requestAnimationFrame(() => {
        sidebarLauncherRef.current?.focus({ preventScroll: true })
      })
    }
  }, [clearSidebarDockTimers])

  useEffect(() => clearSidebarDockTimers, [clearSidebarDockTimers])

  // Escape collapses an expanded unpinned desktop sidebar dock and restores focus to launcher
  useEffect(() => {
    if (!sidebarDockExpanded || sidebarPinned || mobileMenuOpen) return
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && !hasActiveModalOverlay()) {
        event.stopPropagation()
        collapseSidebarDockNow()
        window.requestAnimationFrame(() => {
          sidebarLauncherRef.current?.focus({ preventScroll: true })
        })
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [sidebarDockExpanded, sidebarPinned, mobileMenuOpen, collapseSidebarDockNow])

  // Mobile navigation drawer: body scroll lock, Escape dismiss, keyboard focus trap & focus restore
  useEffect(() => {
    if (!mobileMenuOpen) return
    const releaseScroll = acquireBodyScrollLock()
    const panel = sidebarPanelRef.current
    const raf = window.requestAnimationFrame(() => {
      if (!panel) return
      const target = panel.querySelector<HTMLElement>('.nav-item.active, .nav-item, button:not([disabled])')
      ;(target || panel).focus({ preventScroll: true })
    })
    const onKeyDown = (event: KeyboardEvent) => {
      if (hasActiveModalOverlay()) return
      if (event.key === 'Escape') {
        event.stopPropagation()
        setMobileMenuOpen(false)
        return
      }
      if (event.key === 'Tab' && panel) {
        const nodes = Array.from(
          panel.querySelectorAll<HTMLElement>(
            'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])',
          ),
        ).filter((el) => el.offsetParent !== null || el === document.activeElement)
        if (nodes.length === 0) {
          event.preventDefault()
          panel.focus({ preventScroll: true })
          return
        }
        const first = nodes[0]
        const last = nodes[nodes.length - 1]
        const active = document.activeElement as HTMLElement | null
        if (event.shiftKey) {
          if (!active || active === first || !panel.contains(active)) {
            event.preventDefault()
            last.focus({ preventScroll: true })
          }
        } else if (!active || active === last || !panel.contains(active)) {
          event.preventDefault()
          first.focus({ preventScroll: true })
        }
      }
    }
    window.addEventListener('keydown', onKeyDown)
    return () => {
      window.cancelAnimationFrame(raf)
      window.removeEventListener('keydown', onKeyDown)
      releaseScroll()
      if (mobileMenuBtnRef.current && document.contains(mobileMenuBtnRef.current)) {
        mobileMenuBtnRef.current.focus({ preventScroll: true })
      }
    }
  }, [mobileMenuOpen])

  // Close topbar tools tray on outside click or Escape (only when no Modal/Drawer is above it)
  useEffect(() => {
    if (!topbarToolsOpen) return
    const onDocDown = (event: MouseEvent) => {
      const target = event.target as Node | null
      if (target && topbarToolsRef.current?.contains(target)) return
      setTopbarToolsOpen(false)
    }
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === 'Escape' && !hasActiveModalOverlay()) {
        event.stopPropagation()
        setTopbarToolsOpen(false)
        topbarToolsToggleRef.current?.focus({ preventScroll: true })
      }
    }
    document.addEventListener('mousedown', onDocDown)
    window.addEventListener('keydown', onKeyDown)
    return () => {
      document.removeEventListener('mousedown', onDocDown)
      window.removeEventListener('keydown', onKeyDown)
    }
  }, [topbarToolsOpen])

  // Account-based authentication state
  const [authBooting, setAuthBooting] = useState(true)
  const [authStatus, setAuthStatus] = useState<AuthStatus | null>(null)
  const [logoutConfirmOpen, setLogoutConfirmOpen] = useState(false)
  const [loggingOut, setLoggingOut] = useState(false)
  const [changePwdModalOpen, setChangePwdModalOpen] = useState(false)
  const [loginExiting, setLoginExiting] = useState(false)
  const [consoleEntering, setConsoleEntering] = useState(false)
  const [loginInstanceKey, setLoginInstanceKey] = useState(0)
  const [tabVeil, setTabVeil] = useState<{ key: number; active: boolean }>({ key: 0, active: false })
  const loginExitTimerRef = useRef<number>(0)
  const consoleEnterTimerRef = useRef<number>(0)
  const tabVeilTimerRef = useRef<number>(0)

  const clearAuthTransitionTimers = useCallback(() => {
    window.clearTimeout(loginExitTimerRef.current)
    window.clearTimeout(consoleEnterTimerRef.current)
    window.clearTimeout(tabVeilTimerRef.current)
    loginExitTimerRef.current = 0
    consoleEnterTimerRef.current = 0
    tabVeilTimerRef.current = 0
  }, [])

  useEffect(() => clearAuthTransitionTimers, [clearAuthTransitionTimers])

  const triggerTabVeil = useCallback(() => {
    window.clearTimeout(tabVeilTimerRef.current)
    tabVeilTimerRef.current = 0
    const reducedMotion =
      typeof window !== 'undefined' && window.matchMedia('(prefers-reduced-motion: reduce)').matches
    if (reducedMotion) {
      setTabVeil((prev) => (prev.active ? { ...prev, active: false } : prev))
      return
    }
    setTabVeil((prev) => ({ key: prev.key + 1, active: true }))
    tabVeilTimerRef.current = window.setTimeout(() => {
      tabVeilTimerRef.current = 0
      setTabVeil((prev) => (prev.active ? { ...prev, active: false } : prev))
    }, 480)
  }, [])

  const startAuthTransition = useCallback(
    (opts: { loginFadeOut?: boolean; consoleFadeIn?: boolean }) => {
      clearAuthTransitionTimers()
      setTabVeil((prev) => (prev.active ? { ...prev, active: false } : prev))
      const reducedMotion =
        typeof window !== 'undefined' && window.matchMedia('(prefers-reduced-motion: reduce)').matches
      if (reducedMotion) {
        setLoginExiting(false)
        setConsoleEntering(false)
        return
      }
      if (opts.loginFadeOut) {
        setLoginExiting(true)
        loginExitTimerRef.current = window.setTimeout(() => {
          loginExitTimerRef.current = 0
          setLoginExiting(false)
        }, 600)
      } else {
        setLoginExiting(false)
      }
      if (opts.consoleFadeIn) {
        setConsoleEntering(true)
        consoleEnterTimerRef.current = window.setTimeout(() => {
          consoleEnterTimerRef.current = 0
          setConsoleEntering(false)
        }, 600)
      } else {
        setConsoleEntering(false)
      }
    },
    [clearAuthTransitionTimers],
  )

  // Prometheus metrics modal
  const [metricsModalOpen, setMetricsModalOpen] = useState(false)
  const [metricsText, setMetricsText] = useState('')
  const [metricsLoading, setMetricsLoading] = useState(false)
  const [metricsError, setMetricsError] = useState<string | null>(null)
  const [metricsFilter, setMetricsFilter] = useState('')
  const [metricsSeq, setMetricsSeq] = useState(0)

  const [lastOverviewAt, setLastOverviewAt] = useState<number>(0)
  const overviewPromiseRef = useRef<Promise<ClusterOverview | null> | null>(null)
  const prevOverviewJsonRef = useRef('')
  const prevRuntimeJsonRef = useRef('')
  const authEpochRef = useRef(0)
  const metricsReqSeqRef = useRef(0)
  const [bootError, setBootError] = useState<string | null>(null)

  const isAdmin = !authStatus?.auth_required || authStatus?.role === 'admin'
  const canWrite = !authStatus?.auth_required || authStatus?.role === 'admin' || authStatus?.role === 'operator'
  const isAuthenticated = Boolean(authStatus && (!authStatus.auth_required || authStatus.authenticated))
  const mustChangePassword = Boolean(isAuthenticated && authStatus?.user?.must_change_password)
  const effectiveTab: TabKey = tab === 'users' && !isAdmin ? 'overview' : tab

  const visibleNavItems = useMemo(
    () => BASE_NAV_ITEMS.filter((item) => !item.adminOnly || isAdmin),
    [isAdmin],
  )

  const commitTabNavigation = useCallback(
    (next: TabKey, ctx: NavigationContext = {}) => {
      const hash = navigationHash(next, ctx)
      if (hash !== pageKeyRef.current) {
        triggerTabVeil()
      }
      setLocation({ tab: next, context: ctx })
      setMobileMenuOpen(false)
      if (window.location.hash !== hash) window.history.pushState(null, '', hash)
    },
    [triggerTabVeil],
  )

  const setTab = useCallback(
    (next: TabKey, ctx: NavigationContext = {}) => {
      if (next !== 'overview' && hasUnsavedOverviewRef.current) {
        setMobileMenuOpen(false)
        setPendingNav({ tab: next, ctx })
        return
      }
      commitTabNavigation(next, ctx)
    },
    [commitTabNavigation],
  )

  const handleNavigate = useCallback<Navigate>(
    (t, ctx) => {
      const next = VALID_TABS.find((value) => value === t)
      if (next) setTab(next, ctx)
    },
    [setTab],
  )

  // Redirect away from admin-only tabs if current user is not admin (replaceState avoids Back-button trap)
  useEffect(() => {
    if (isAuthenticated && !mustChangePassword && tab === 'users' && !isAdmin) {
      const hash = navigationHash('overview', {})
      pageKeyRef.current = hash
      setLocation({ tab: 'overview', context: {} })
      setMobileMenuOpen(false)
      if (window.location.hash !== hash) window.history.replaceState(null, '', hash)
    }
  }, [isAuthenticated, mustChangePassword, tab, isAdmin])

  useEffect(() => {
    const onNav = () => {
      const next = readLocation()
      const nextHash = navigationHash(next.tab, next.context)
      if (nextHash !== pageKeyRef.current) {
        pageKeyRef.current = nextHash
        triggerTabVeil()
      }
      setLocation(next)
    }
    window.addEventListener('hashchange', onNav)
    window.addEventListener('popstate', onNav)
    return () => {
      window.removeEventListener('hashchange', onNav)
      window.removeEventListener('popstate', onNav)
    }
  }, [triggerTabVeil])

  const handleToggleAutoRefresh = useCallback(() => setAutoRefresh((v) => !v), [])
  const handleUnsavedOverviewChange = useCallback((unsaved: boolean) => {
    hasUnsavedOverviewRef.current = unsaved
  }, [])

  // Ensure pointer glow stays disabled and track scroll for modal surface reflections
  useEffect(() => {
    document.documentElement.classList.remove('pointer-glow-enabled')
    let scrollFrame = 0
    let prevX = ''
    let prevY = ''
    let prevXAlt = ''
    let prevYAlt = ''

    const onScroll = () => {
      if (!hasActiveModalOverlay()) return
      window.cancelAnimationFrame(scrollFrame)
      scrollFrame = window.requestAnimationFrame(() => {
        scrollFrame = 0
        if (!hasActiveModalOverlay()) return
        const scroller = document.scrollingElement
        const scrollTop = Math.max(0, scroller?.scrollTop || window.scrollY || 0)
        const viewportH = window.innerHeight || 1
        const scrollRange = Math.max(1, (scroller?.scrollHeight || 1) - viewportH)
        const progress = Math.min(1, scrollTop / scrollRange)
        const drift = Math.sin(scrollTop * 0.006) * 4
        const nextX = `${Math.round((18 + progress * 56 + drift) * 10) / 10}%`
        const nextY = `${Math.round((-10 + progress * 78) * 10) / 10}%`
        const nextXAlt = `${Math.round((104 - progress * 58 - drift) * 10) / 10}%`
        const nextYAlt = `${Math.round((112 - progress * 76) * 10) / 10}%`
        if (nextX === prevX && nextY === prevY && nextXAlt === prevXAlt && nextYAlt === prevYAlt) return
        prevX = nextX
        prevY = nextY
        prevXAlt = nextXAlt
        prevYAlt = nextYAlt
        const root = document.documentElement
        root.style.setProperty('--modal-liquid-x', nextX)
        root.style.setProperty('--modal-liquid-y', nextY)
        root.style.setProperty('--modal-liquid-x-alt', nextXAlt)
        root.style.setProperty('--modal-liquid-y-alt', nextYAlt)
      })
    }

    window.addEventListener('scroll', onScroll, { passive: true, capture: true })
    return () => {
      window.cancelAnimationFrame(scrollFrame)
      window.removeEventListener('scroll', onScroll, true)
    }
  }, [])

  const notify = useCallback((msg: string, type?: ToastType) => {
    setToast({ msg, type: type || inferToastType(msg) })
  }, [])

  useEffect(() => {
    if (!toast) return
    const timer = setTimeout(() => setToast(null), 5500)
    return () => clearTimeout(timer)
  }, [toast])

  const resetSessionUiState = useCallback(() => {
    metricsReqSeqRef.current += 1
    setSyncing(false)
    setInitialLoading(false)
    setLastOverviewAt(0)
    setMetricsModalOpen(false)
    setMetricsText('')
    setMetricsError(null)
    setMetricsFilter('')
    setMetricsLoading(false)
    setChangePwdModalOpen(false)
    setLogoutConfirmOpen(false)
    setTopbarToolsOpen(false)
    setMobileMenuOpen(false)
    setPendingNav(null)
    hasUnsavedOverviewRef.current = false
  }, [])

  useEffect(() => {
    setOnUnauthorized(() => {
      authEpochRef.current += 1
      overviewPromiseRef.current = null
      clearAuthTransitionTimers()
      resetSessionUiState()
      setLoginExiting(false)
      setConsoleEntering(false)
      setTabVeil((prev) => (prev.active ? { ...prev, active: false } : prev))
      setLoginInstanceKey((k) => k + 1)
      setAuthStatus((prev) => ({
        auth_required: true,
        auth_mode: 'account',
        authenticated: false,
        role: '',
        user: null,
        version: prev?.version,
      }))
      setOverview(null)
      setRuntime(null)
      prevOverviewJsonRef.current = ''
      prevRuntimeJsonRef.current = ''
    })
    setOnMustChangePassword(() => {
      setAuthStatus((prev) =>
        prev?.user
          ? {
              ...prev,
              user: { ...prev.user, must_change_password: true },
            }
          : prev,
      )
    })
    return () => {
      setOnUnauthorized(null)
      setOnMustChangePassword(null)
    }
  }, [clearAuthTransitionTimers, resetSessionUiState])

  const fetchOverview = useCallback(async (forceTimestamp: boolean): Promise<ClusterOverview | null> => {
    if (overviewPromiseRef.current) return overviewPromiseRef.current
    const epoch = authEpochRef.current
    let p!: Promise<ClusterOverview | null>
    p = (async () => {
      try {
        const [ov, rt] = await Promise.all([api.overview(), api.clusterRuntime().catch(() => null)])
        if (epoch !== authEpochRef.current) return null
        let changed = false
        const nextOvJson = JSON.stringify(ov)
        if (nextOvJson !== prevOverviewJsonRef.current) {
          prevOverviewJsonRef.current = nextOvJson
          setOverview(ov)
          changed = true
        }
        if (rt) {
          const nextRtJson = JSON.stringify(rt)
          if (nextRtJson !== prevRuntimeJsonRef.current) {
            prevRuntimeJsonRef.current = nextRtJson
            setRuntime(rt)
            changed = true
          }
        }
        if (changed || forceTimestamp) {
          setLastOverviewAt(Date.now())
        }
        setApiError((prev) => (prev === null ? prev : null))
        return ov
      } catch (e: unknown) {
        if (epoch !== authEpochRef.current) return null
        setApiError((e as Error).message || '无法连接控制面接口')
        return null
      } finally {
        if (overviewPromiseRef.current === p) {
          overviewPromiseRef.current = null
        }
        if (epoch === authEpochRef.current) {
          setInitialLoading(false)
        }
      }
    })()
    overviewPromiseRef.current = p
    return p
  }, [])

  const loadOverview = useCallback((): Promise<ClusterOverview | null> => fetchOverview(true), [fetchOverview])

  // Probe authentication status on boot (and prefetch active lazy tab chunk in parallel)
  useEffect(() => {
    let active = true
    prefetchTab(tab)
    api
      .authStatus()
      .then(async (st) => {
        if (!active) return
        setAuthStatus(st)
        if ((!st.auth_required || st.authenticated) && !st.user?.must_change_password) {
          // Wait briefly (up to 220ms) for initial overview so fast reloads paint populated topology in one smooth fade-in
          await Promise.race([
            loadOverview(),
            new Promise<void>((resolve) => window.setTimeout(resolve, 220)),
          ])
          if (!active) return
          startAuthTransition({ consoleFadeIn: true })
          setAuthBooting(false)
        } else {
          setAuthBooting(false)
          setInitialLoading(false)
        }
      })
      .catch((err: unknown) => {
        if (!active) return
        const msg = err instanceof Error ? err.message : ''
        setBootError(
          msg && !/failed to fetch|networkerror|load failed/i.test(msg)
            ? `连接控制面失败：${msg}`
            : '暂时无法连接到控制面服务，请确认控制面已启动且接口地址配置正确',
        )
        setAuthStatus({ auth_required: true, auth_mode: 'account', authenticated: false, role: '', user: null })
        setAuthBooting(false)
        setInitialLoading(false)
      })
    return () => {
      active = false
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [loadOverview, startAuthTransition])

  useEffect(() => {
    if (!autoRefresh || !isAuthenticated || mustChangePassword) return
    const tick = () => {
      if (typeof document !== 'undefined' && document.hidden) return
      void fetchOverview(false)
    }
    const id = setInterval(tick, 3000)
    const onVis = () => {
      if (!document.hidden) void fetchOverview(false)
    }
    document.addEventListener('visibilitychange', onVis)
    return () => {
      clearInterval(id)
      document.removeEventListener('visibilitychange', onVis)
    }
  }, [fetchOverview, autoRefresh, isAuthenticated, mustChangePassword])

  const loadMetrics = useCallback(async () => {
    const epoch = authEpochRef.current
    const seq = ++metricsReqSeqRef.current
    setMetricsLoading(true)
    setMetricsError(null)
    try {
      const text = await api.getMetricsText()
      if (epoch !== authEpochRef.current || seq !== metricsReqSeqRef.current) return
      setMetricsText(text)
      setMetricsSeq((n) => n + 1)
    } catch (e: unknown) {
      if (epoch !== authEpochRef.current || seq !== metricsReqSeqRef.current) return
      setMetricsError((e as Error).message)
    } finally {
      if (epoch === authEpochRef.current && seq === metricsReqSeqRef.current) {
        setMetricsLoading(false)
      }
    }
  }, [])

  const openMetricsModal = useCallback(() => {
    setMetricsModalOpen(true)
    void loadMetrics()
  }, [loadMetrics])

  const closeMetricsModal = useCallback(() => {
    metricsReqSeqRef.current += 1
    setMetricsModalOpen(false)
    setMetricsLoading(false)
    setMetricsText('')
    setMetricsError(null)
  }, [])

  const handleLoginSuccess = useCallback(
    (user: ConsoleUser) => {
      authEpochRef.current += 1
      overviewPromiseRef.current = null
      setBootError(null)
      startAuthTransition({
        loginFadeOut: true,
        consoleFadeIn: !user.must_change_password,
      })
      setAuthStatus((prev) => ({
        auth_required: true,
        auth_mode: 'account',
        authenticated: true,
        role: user.role,
        user,
        demo_endpoints: prev?.demo_endpoints,
        version: prev?.version,
      }))
      setApiError(null)
      if (!user.must_change_password) {
        setInitialLoading(true)
        notify(`欢迎回来，${user.display_name || user.username}（${roleDisplayLabel(user.role)}）`, 'success')
        void loadOverview()
      }
    },
    [loadOverview, notify, startAuthTransition],
  )

  const handlePasswordUpdated = useCallback(
    (user: ConsoleUser) => {
      authEpochRef.current += 1
      overviewPromiseRef.current = null
      setBootError(null)
      startAuthTransition({ consoleFadeIn: true })
      setAuthStatus((prev) => ({
        auth_required: true,
        auth_mode: 'account',
        authenticated: true,
        role: user.role,
        user,
        demo_endpoints: prev?.demo_endpoints,
        version: prev?.version,
      }))
      setApiError(null)
      setInitialLoading(true)
      notify('密码已更新，已安全进入控制台', 'success')
      void loadOverview()
    },
    [loadOverview, notify, startAuthTransition],
  )

  const performLogout = useCallback(async () => {
    authEpochRef.current += 1
    overviewPromiseRef.current = null
    setLoggingOut(true)
    try {
      await api.logout()
    } catch {
      clearConsoleToken()
    } finally {
      clearAuthTransitionTimers()
      resetSessionUiState()
      setLoginExiting(false)
      setConsoleEntering(false)
      setTabVeil((prev) => (prev.active ? { ...prev, active: false } : prev))
      setLoginInstanceKey((k) => k + 1)
      setLoggingOut(false)
      setOverview(null)
      setRuntime(null)
      setApiError(null)
      setBootError(null)
      prevOverviewJsonRef.current = ''
      prevRuntimeJsonRef.current = ''
      setAuthStatus((prev) => ({
        auth_required: true,
        auth_mode: 'account',
        authenticated: false,
        role: '',
        user: null,
        version: prev?.version,
      }))
      notify('已安全退出登录', 'info')
    }
  }, [clearAuthTransitionTimers, notify, resetSessionUiState])

  const handleSyncNow = async () => {
    const epoch = authEpochRef.current
    setSyncing(true)
    try {
      const res = await api.triggerSync()
      if (epoch !== authEpochRef.current) return
      prevOverviewJsonRef.current = JSON.stringify(res.overview)
      setOverview(res.overview)
      setLastOverviewAt(Date.now())
      const errKeys = Object.keys(res.errors || {})
      if (errKeys.length > 0) {
        notify(`以下节点未完成本轮同步：${errKeys.join('、')}`, 'warning')
      } else {
        notify(overview?.mode === 'graph' ? '全图同步轮次已完成。' : '全树同步轮次已完成。', 'success')
      }
    } catch (e: unknown) {
      if (epoch !== authEpochRef.current) return
      notify(`同步失败：${(e as Error).message}`, 'error')
    } finally {
      if (epoch === authEpochRef.current) setSyncing(false)
    }
  }

  const atmosphereLayer = (
    <div className="app-atmosphere" aria-hidden="true">
      <i className="atmosphere-grid" />
      <i className="atmosphere-noise" />
    </div>
  )

  const toastBanner = toast && (
    <div
      className={`toast toast-${toast.type}`}
      role={toast.type === 'error' ? 'alert' : 'status'}
      aria-live={toast.type === 'error' ? 'assertive' : 'polite'}
    >
      <span style={{ flex: 1 }}>{toast.msg}</span>
      <button
        type="button"
        onClick={() => setToast(null)}
        style={{
          background: 'transparent',
          border: 'none',
          color: 'inherit',
          opacity: 0.8,
          cursor: 'pointer',
          padding: 0,
          display: 'inline-flex',
        }}
        aria-label="关闭通知"
      >
        <X size={14} />
      </button>
    </div>
  )

  const currentNav = visibleNavItems.find((i) => i.key === effectiveTab) || visibleNavItems[0]
  const activeNavIndex = visibleNavItems.findIndex((i) => i.key === effectiveTab)
  const currentUser = authStatus?.user
  const avatarLetter = (currentUser?.display_name || currentUser?.username || 'A').slice(0, 1).toUpperCase()
  const pendingAlertCount = (overview?.pending_conflicts ?? 0) + (overview?.pending_dlq ?? 0)
  const dockExpanded = sidebarPinned || sidebarDockExpanded

  const showLoginLayer = !authBooting && (!isAuthenticated || loginExiting)

  return (
    <>
      {atmosphereLayer}
      {authBooting ? (
        <div className="boot-screen">
          <div className="boot-card">
            <div className="auth-loader-visual" aria-hidden="true">
              <span className="auth-loader-ring ring-a" />
              <span className="auth-loader-ring ring-b" />
              <span className="auth-loader-core">
                <GitBranch size={22} strokeWidth={2.4} />
              </span>
            </div>
            <div className="boot-label">正在连接 TreeSync 控制面…</div>
          </div>
        </div>
      ) : !isAuthenticated ? null : mustChangePassword && authStatus?.user ? (
        <ChangePasswordPage
          user={authStatus.user}
          onChanged={handlePasswordUpdated}
          onLogout={performLogout}
        />
      ) : (
        <div
          className={`app-shell ${sidebarPinned ? 'sidebar-pinned' : 'has-sidebar-dock'}`.trim()}
        >
        {tabVeil.active && !consoleEntering && !loginExiting && (
          <div key={`tab-veil-${tabVeil.key}`} className="tab-switch-veil" aria-hidden="true" />
        )}
        <TopProgressBar active={syncing || initialLoading} />
        {mobileMenuOpen && <div className="sidebar-overlay" onClick={() => setMobileMenuOpen(false)} />}

        <div
          className={`sidebar-dock ${dockExpanded ? 'expanded' : ''} ${sidebarDockClosing && !sidebarPinned ? 'closing' : ''} ${sidebarPinned ? 'pinned' : ''}`.trim()}
          onMouseEnter={cancelSidebarDockCollapse}
          onMouseLeave={scheduleSidebarDockCollapse}
          onFocus={cancelSidebarDockCollapse}
          onBlur={(e) => {
            if (!e.currentTarget.contains(e.relatedTarget as Node | null)) {
              scheduleSidebarDockCollapse()
            }
          }}
        >
          <button
            ref={sidebarLauncherRef}
            type="button"
            className={`liquid-dock-launcher sidebar-dock-launcher ${dockExpanded ? 'hidden' : ''} ${sidebarDockClosing && !sidebarPinned ? 'closing' : ''}`.trim()}
            aria-expanded={dockExpanded}
            aria-controls="console-sidebar-panel"
            aria-label="展开导航菜单"
            title={pendingAlertCount > 0 ? `展开导航菜单（${pendingAlertCount} 条待处理异常）` : '展开导航菜单'}
            onPointerEnter={onSidebarLauncherPointerMove}
            onPointerMove={onSidebarLauncherPointerMove}
            onPointerLeave={cancelSidebarDockExpand}
            onClick={onSidebarLauncherClick}
          >
            <span className="liquid-dock-orb" aria-hidden="true">
              ≡
            </span>
          </button>
          {pendingAlertCount > 0 && !dockExpanded && (
            <span
              className={`sidebar-dock-alert-dot ${(overview?.pending_dlq ?? 0) > 0 ? 'danger' : 'warning'}`}
              aria-hidden="true"
            />
          )}
          <span
            className={`sidebar-dock-preview ${sidebarDockClosing && !sidebarPinned ? 'closing' : ''}`.trim()}
            aria-hidden="true"
          />

          <aside
            ref={sidebarPanelRef}
            id="console-sidebar-panel"
            tabIndex={-1}
            role={mobileMenuOpen ? 'dialog' : undefined}
            aria-modal={mobileMenuOpen ? true : undefined}
            aria-label="主导航菜单"
            className={`sidebar ${mobileMenuOpen ? 'sidebar-open' : ''}`.trim()}
          >
            <div className="sidebar-brand">
              <div className="brand-row">
                <div className="brand-icon">
                  <GitBranch size={18} strokeWidth={2.4} />
                </div>
                <div className="brand-copy">
                  <div className="brand-title">
                    Tree<span>Sync</span>
                  </div>
                  <div className="brand-sub">分布式同步控制台</div>
                </div>
              </div>
              <button
                type="button"
                className={`sidebar-collapse-btn ${sidebarPinned ? 'pinned' : ''}`.trim()}
                aria-label={sidebarPinned ? '取消固定侧边栏' : '固定展开侧边栏'}
                title={sidebarPinned ? '取消固定（移出自动收起）' : '固定展开侧边栏'}
                onClick={toggleSidebarPin}
              >
                {sidebarPinned ? <PinOff size={13} /> : <Pin size={13} />}
              </button>
            </div>

            <nav className="nav-list">
              <div className="nav-list-inner">
                <LiquidListIndicator index={activeNavIndex} itemHeight="44px" gap="6px" radius="12px" />
                {visibleNavItems.map((item) => (
                  <button
                    key={item.key}
                    type="button"
                    className={`nav-item ${effectiveTab === item.key ? 'active' : ''}`}
                    aria-current={effectiveTab === item.key ? 'page' : undefined}
                    onMouseEnter={() => prefetchTab(item.key)}
                    onFocus={() => prefetchTab(item.key)}
                    onClick={(e) => {
                      // Prevent click-through when hovering the launcher expands the floating dock
                      // directly underneath the user's cursor right before pointer click completes.
                      if (
                        e.detail > 0 &&
                        !sidebarPinnedRef.current &&
                        !mobileMenuOpen &&
                        performance.now() - dockHoverExpandedAtRef.current < 240
                      ) {
                        return
                      }
                      setTab(item.key)
                    }}
                  >
                    <span className="nav-item-left">
                      <span className="nav-icon-badge" aria-hidden="true">
                        {item.icon}
                      </span>
                      <span className="nav-label">{item.label}</span>
                    </span>
                    {item.key === 'conflicts' && (overview?.pending_conflicts ?? 0) > 0 && (
                      <span className="nav-badge warning">{overview?.pending_conflicts}</span>
                    )}
                    {item.key === 'events' && (overview?.pending_dlq ?? 0) > 0 && (
                      <span className="nav-badge danger">{overview?.pending_dlq}</span>
                    )}
                  </button>
                ))}
              </div>
            </nav>

            <div className="sidebar-footer">
              <div className="sidebar-runtime-card">
                <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 4 }}>
                  <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                    <Activity size={13} color={apiError ? '#ff6f91' : '#61e8b2'} />
                    <strong style={{ color: 'var(--text-primary)' }}>{runtime?.version || authStatus?.version || 'v1.4.5'}</strong>
                  </span>
                  {runtime && (
                    <span
                      className={`badge ${runtime.is_leader ? 'badge-green' : 'badge-amber'}`}
                      style={{ fontSize: 10, padding: '1px 7px' }}
                    >
                      {runtime.is_leader ? '主节点 Leader' : '热备 Standby'}
                    </span>
                  )}
                </div>
                <div>
                  配置 v{overview?.config_version ?? 1} · {overview?.online_nodes ?? 0}/{overview?.total_nodes ?? 0} 节点在线
                </div>
                {runtime && (
                  <div style={{ fontSize: 10.5, color: 'var(--text-muted)', marginTop: 3 }}>
                    托管表 {runtime.active_synced_tables.length} 张 · 熔断 {runtime.open_peers.length} 路
                  </div>
                )}
              </div>

              {authStatus?.auth_required && currentUser && (
                <div className="sidebar-account">
                  <div className="account-avatar" title={currentUser.username}>
                    {avatarLetter}
                  </div>
                  <div className="account-identity">
                    <b title={currentUser.username}>{currentUser.display_name || currentUser.username}</b>
                    <span>{roleDisplayLabel(currentUser.role)}</span>
                  </div>
                  <div className="account-actions">
                    <button
                      type="button"
                      className="account-action-btn account-pwd-btn"
                      title="修改个人密码"
                      aria-label="修改个人密码"
                      onClick={() => {
                        if (!sidebarPinned) collapseSidebarDockNow()
                        setChangePwdModalOpen(true)
                      }}
                    >
                      <KeyRound size={13} />
                    </button>
                    <button
                      type="button"
                      className="account-action-btn danger"
                      title="退出登录"
                      aria-label="退出登录"
                      onClick={() => {
                        if (!sidebarPinned) collapseSidebarDockNow()
                        setLogoutConfirmOpen(true)
                      }}
                    >
                      <LogOut size={13} />
                    </button>
                  </div>
                </div>
              )}
            </div>
          </aside>
        </div>

        <div className="main-area">
          <header className="topbar">
            <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
              <button
                ref={mobileMenuBtnRef}
                type="button"
                className="icon-btn mobile-menu-btn"
                aria-expanded={mobileMenuOpen}
                aria-controls="console-sidebar-panel"
                onClick={() => setMobileMenuOpen((v) => !v)}
                aria-label={mobileMenuOpen ? '关闭导航菜单' : '展开导航菜单'}
              >
                <Menu size={18} />
              </button>
              <div
                key={currentNav?.key || 'overview'}
                className="topbar-title topbar-title-fade"
              >
                {currentNav?.label}
              </div>
            </div>
            <div className="topbar-actions">
              {overview?.failover_active && <span className="badge badge-amber">容灾直连旁路激活中</span>}
              <div
                ref={topbarToolsRef}
                className={`topbar-tools-dock ${topbarToolsOpen ? 'open' : ''}`.trim()}
              >
                <div
                  id="topbar-tools-tray"
                  className="topbar-tools-tray"
                  aria-hidden={!topbarToolsOpen}
                >
                  <div className="topbar-tools-tray-inner">
                    <a
                      className="btn btn-sm"
                      href={getDocsUrl()}
                      target="_blank"
                      rel="noreferrer"
                      tabIndex={topbarToolsOpen ? 0 : -1}
                    >
                      <BookOpen size={13} /> 使用文档
                    </a>
                    <a
                      className="btn btn-sm"
                      href={getOnboardingDocsUrl()}
                      target="_blank"
                      rel="noreferrer"
                      tabIndex={topbarToolsOpen ? 0 : -1}
                    >
                      <Rocket size={13} /> 上线指南
                    </a>
                    <a
                      className="btn btn-sm"
                      href={getImplDocsUrl()}
                      target="_blank"
                      rel="noreferrer"
                      tabIndex={topbarToolsOpen ? 0 : -1}
                    >
                      <Cpu size={13} /> 实现原理
                    </a>
                    <button
                      type="button"
                      className="btn btn-sm"
                      tabIndex={topbarToolsOpen ? 0 : -1}
                      onClick={() => {
                        setTopbarToolsOpen(false)
                        openMetricsModal()
                      }}
                      title="通过 Authorization 请求头安全查看 Prometheus /metrics 监控指标"
                    >
                      <Activity size={13} /> 监控指标
                    </button>
                    {canWrite && (
                      <HoverTip
                        preferPlacement="bottom"
                        maxWidth={390}
                        content={
                          overview?.mode === 'graph' ? (
                            <div className="tip-card">
                              <div className="tip-card-title">立即全图同步 · 触发多子图全边收敛</div>
                              <p className="tip-card-desc">
                                立即对当前自由多子图拓扑中所有已启用连线执行增量捕获与跨边同步，快速追平多子图之间的增量变更并刷新实时监控指标。
                              </p>
                              <div className="tip-card-note">
                                仅同步已启用连线的增量变更（不锁业务表、不替代存量初始化）；正常运行时实时 WS 隧道与定时调度器会自动持续同步。
                              </div>
                            </div>
                          ) : (
                            <div className="tip-card">
                              <div className="tip-card-title">立即全树同步 · 手动触发全链路收敛</div>
                              <p className="tip-card-desc">
                                不等待定时轮询周期，立即按「<strong>下级节点 → 上级节点 → 根节点</strong>（自底向上）再{' '}
                                <strong>根节点 → 上级节点 → 下级节点</strong>（自顶向下）」连续执行 <strong>3 轮</strong>
                                全树增量同步，先采集各在线节点的本地 Outbox 变更再逐层双向拉推，并实时刷新拓扑状态。
                              </p>
                              <div className="tip-card-sub">典型使用举例</div>
                              <ul className="tip-card-list">
                                <li>
                                  <strong>新增规则或恢复节点后</strong>：刚为某张业务表启用同步规则，或刚解除离线节点暂停，点击可立刻完成跨级数据收敛。
                                </li>
                                <li>
                                  <strong>联调验证写入结果</strong>：在「多节点数据工作台」或业务库修改记录后，点击即可马上把变更同步到根节点及上下级节点核对。
                                </li>
                                <li>
                                  <strong>链路恢复排查</strong>：中间层节点网络闪断恢复后触发一次，可加速追平积压变更并直接提示仍未连通的异常节点。
                                </li>
                              </ul>
                              <div className="tip-card-note">
                                仅同步已启用规则的增量变更（不锁业务表、不替代整库初始化）；正常运行时后台引擎会自动持续同步。
                              </div>
                            </div>
                          )
                        }
                      >
                        <button
                          type="button"
                          className="btn btn-primary btn-sm"
                          disabled={syncing}
                          tabIndex={topbarToolsOpen ? 0 : -1}
                          onClick={handleSyncNow}
                        >
                          <RefreshCw size={13} className={syncing ? 'spin' : ''} />{' '}
                          {syncing
                            ? overview?.mode === 'graph'
                              ? '全图同步中...'
                              : '全树同步中...'
                            : overview?.mode === 'graph'
                              ? '立即全图同步'
                              : '立即全树同步'}
                        </button>
                      </HoverTip>
                    )}
                  </div>
                </div>
                <button
                  ref={topbarToolsToggleRef}
                  type="button"
                  className={`topbar-tools-toggle ${topbarToolsOpen ? 'active' : ''}`.trim()}
                  aria-expanded={topbarToolsOpen}
                  aria-controls="topbar-tools-tray"
                  aria-label={topbarToolsOpen ? '收起快捷工具栏' : '展开快捷工具栏'}
                  title={
                    topbarToolsOpen
                      ? '收起快捷工具栏'
                      : overview?.mode === 'graph'
                        ? '展开文档、监控指标与全图同步'
                        : '展开文档、监控指标与全树同步'
                  }
                  onClick={() => setTopbarToolsOpen((v) => !v)}
                >
                  {topbarToolsOpen ? (
                    <X size={14} />
                  ) : syncing ? (
                    <>
                      <RefreshCw size={13} className="spin" />
                      <span>同步中</span>
                    </>
                  ) : (
                    <>
                      <LayoutGrid size={14} />
                      <span>快捷工具</span>
                    </>
                  )}
                </button>
              </div>
            </div>
          </header>

          <main className="page-content">
            {apiError && (
              <div
                className="banner banner-danger"
                style={{ marginBottom: 14, alignItems: 'flex-start', flexDirection: 'column', gap: 6 }}
              >
                <div style={{ display: 'flex', justifyContent: 'space-between', width: '100%', alignItems: 'center', gap: 10 }}>
                  <div>
                    <strong>暂时无法连接控制面服务：</strong>
                    {apiError}
                  </div>
                  <button type="button" className="btn btn-sm" onClick={loadOverview}>
                    <RefreshCw size={12} /> 立即重连
                  </button>
                </div>
                <div style={{ fontSize: 12 }}>
                  排查步骤：① 确认根节点控制面已启动（<strong>控制面默认端口为 <code>27320</code></strong>，请勿误填数据面端口{' '}
                  <code>27310</code>）；② 当前前端接口地址为 <code>{getApiBase() || '同源 /api 代理'}</code>，前后端分端口部署请检查{' '}
                  <code>config.js</code> 中的 <code>apiBase</code> 或 Nginx 反代规则。
                </div>
              </div>
            )}

            <Suspense fallback={<LoadingBanner text="正在加载页面模块..." />}>
              <div key={pageKey} className="tab-pane-fade-in">
                {effectiveTab === 'overview' && (
                  <OverviewPage
                    overview={overview}
                    runtime={runtime}
                    canWrite={canWrite}
                    autoRefresh={autoRefresh}
                    apiError={apiError}
                    lastRefreshedAt={lastOverviewAt}
                    onToggleAutoRefresh={handleToggleAutoRefresh}
                    onRefresh={loadOverview}
                    onUnsavedStateChange={handleUnsavedOverviewChange}
                    notify={notify}
                    onNavigate={handleNavigate}
                  />
                )}
                {effectiveTab === 'nodes' && (
                  <NodesPage
                    overview={overview}
                    runtime={runtime}
                    canWrite={canWrite}
                    onRefresh={loadOverview}
                    onNavigate={handleNavigate}
                    notify={notify}
                  />
                )}
                {effectiveTab === 'rules' && (
                  <RulesPage
                    overview={overview}
                    canWrite={canWrite}
                    onRefresh={loadOverview}
                    onNavigate={handleNavigate}
                    notify={notify}
                  />
                )}
                {effectiveTab === 'workbench' && (
                  <WorkbenchPage
                    context={context}
                    mode={overview?.mode}
                    canWrite={canWrite}
                    demoEndpoints={authStatus?.demo_endpoints}
                    onRefresh={loadOverview}
                    notify={notify}
                    onNavigate={handleNavigate}
                  />
                )}
                {effectiveTab === 'conflicts' && (
                  <ConflictsPage
                    context={context}
                    mode={overview?.mode}
                    canWrite={canWrite}
                    onRefresh={loadOverview}
                    notify={notify}
                  />
                )}
                {effectiveTab === 'reconcile' && (
                  <ReconcilePage
                    context={context}
                    mode={overview?.mode}
                    localNodeId={runtime?.node_id || ''}
                    canWrite={canWrite}
                    onRefresh={loadOverview}
                    notify={notify}
                  />
                )}
                {effectiveTab === 'events' && (
                  <EventsDLQPage
                    context={context}
                    mode={overview?.mode}
                    hasPendingDlq={(overview?.pending_dlq ?? 0) > 0}
                    canWrite={canWrite}
                    onNavigate={handleNavigate}
                    onRefresh={loadOverview}
                    notify={notify}
                  />
                )}
                {effectiveTab === 'users' && isAdmin && (
                  <UsersPage
                    currentUser={currentUser ?? null}
                    onCurrentUserUpdated={(updated) =>
                      setAuthStatus((prev) => (prev ? { ...prev, user: updated } : prev))
                    }
                    notify={notify}
                  />
                )}
              </div>
            </Suspense>
          </main>
        </div>

        <Modal
          open={metricsModalOpen}
          onClose={closeMetricsModal}
          title="Prometheus 监控指标 (/metrics)"
          subtitle="通过 Authorization 请求头安全拉取，凭据不会写入浏览器地址栏或访问日志"
          width={820}
          footer={
            <>
              <button type="button" className="btn btn-sm" disabled={metricsLoading} onClick={loadMetrics}>
                <RefreshCw size={12} className={metricsLoading ? 'spin' : ''} /> 刷新指标
              </button>
              <button
                type="button"
                className="btn btn-sm"
                disabled={!metricsText}
                onClick={async () => {
                  try {
                    await navigator.clipboard.writeText(metricsText)
                    notify('已复制完整 Prometheus 监控指标文本', 'success')
                  } catch {
                    notify('复制失败，请手动选中文本复制', 'warning')
                  }
                }}
              >
                <Copy size={12} /> 复制全部
              </button>
              <button
                type="button"
                className="btn btn-sm"
                disabled={!metricsText}
                onClick={() => {
                  const blob = new Blob([metricsText], { type: 'text/plain;charset=utf-8' })
                  const url = URL.createObjectURL(blob)
                  const a = document.createElement('a')
                  a.href = url
                  a.download = `treesync-metrics-${new Date().toISOString().replace(/[:.]/g, '-')}.prom`
                  a.click()
                  window.setTimeout(() => URL.revokeObjectURL(url), 1000)
                }}
              >
                <Download size={12} /> 导出 .prom
              </button>
              <button
                type="button"
                className="btn btn-primary btn-sm"
                onClick={closeMetricsModal}
              >
                关闭
              </button>
            </>
          }
        >
          {metricsModalOpen && (
            <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
              <div style={{ display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' }}>
                <div className="search-box" style={{ flex: '1 1 260px' }}>
                  <Search size={13} />
                  <input
                    placeholder="按指标名过滤（如 outbox、dlq、leader、gc）..."
                    value={metricsFilter}
                    onChange={(e) => setMetricsFilter(e.target.value)}
                  />
                </div>
                <span style={{ fontSize: 12, color: 'var(--text-muted)' }}>
                  Prometheus 外部抓取建议使用专用 <code>console_metrics_token</code> 并通过 <code>Authorization: Bearer</code> 请求头认证
                </span>
              </div>
              {metricsError && (
                <div className="banner banner-danger" style={{ marginBottom: 0, fontSize: 12.5 }}>
                  加载监控指标失败：{metricsError}
                </div>
              )}
              {metricsLoading && !metricsText ? (
                <LoadingBanner text="正在拉取 Prometheus 监控指标..." />
              ) : (
                <pre
                  key={`metrics-${metricsSeq}`}
                  className={`json-viewer metrics-viewer ${metricsLoading ? 'data-loading-dim' : 'data-fade-in'}`}
                  style={{
                    fontSize: 11.5,
                    wordBreak: 'break-all',
                  }}
                >
                  {(() => {
                    const q = metricsFilter.trim().toLowerCase()
                    if (!q) return metricsText || '# 暂无指标数据'
                    const matched = metricsText
                      .split('\n')
                      .filter((line) => line.toLowerCase().includes(q))
                      .join('\n')
                    return matched || `# 未匹配到包含 "${metricsFilter}" 的指标行`
                  })()}
                </pre>
              )}
            </div>
          )}
        </Modal>

        <ConfirmDialog
          open={Boolean(pendingNav)}
          options={
            pendingNav
              ? {
                  title: '编排画布存在未保存至服务端的修改',
                  message: '当前画布草稿正在保存或最近一次保存失败，切换页面将卸载画布并可能丢失未保存修改。建议先返回画布确认保存成功后再离开。',
                  confirmText: '仍要切换页面',
                  cancelText: '留在编排画布',
                  tone: 'warning',
                }
              : null
          }
          onCancel={() => setPendingNav(null)}
          onConfirm={() => {
            const target = pendingNav
            setPendingNav(null)
            hasUnsavedOverviewRef.current = false
            if (target) commitTabNavigation(target.tab, target.ctx)
          }}
        />

        {currentUser && (
          <ChangePasswordModal
            open={changePwdModalOpen}
            username={currentUser.username}
            onClose={() => setChangePwdModalOpen(false)}
            onChanged={(u) => {
              setAuthStatus((prev) => (prev ? { ...prev, user: u } : prev))
              notify('个人密码已修改成功', 'success')
            }}
          />
        )}

        <ConfirmDialog
          open={logoutConfirmOpen}
          busy={loggingOut}
          options={{
            title: '确认退出登录？',
            message: '退出后将清除当前浏览器的登录会话并吊销服务端令牌，再次进入控制台需重新验证账号与密码。',
            confirmText: '退出登录',
            cancelText: '取消',
            tone: 'danger',
          }}
          onCancel={() => setLogoutConfirmOpen(false)}
          onConfirm={() => void performLogout()}
        />
        </div>
      )}
      {!authBooting && isAuthenticated && !mustChangePassword && consoleEntering && !loginExiting && (
        <div className="console-enter-veil" aria-hidden="true" />
      )}
      {showLoginLayer && (
        <LoginPage
          key={`console-login-${loginInstanceKey}`}
          exiting={loginExiting}
          bootError={bootError}
          onSuccess={handleLoginSuccess}
        />
      )}
      {!authBooting && toastBanner}
    </>
  )
}
