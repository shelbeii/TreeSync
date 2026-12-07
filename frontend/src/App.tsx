import { Navigate, NavigationContext, navigationHash, readNavigation } from './utils/navigation'
import React, { Suspense, useCallback, useEffect, useRef, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  BookOpen,
  Cpu,
  Database,
  FileClock,
  GitBranch,
  KeyRound,
  LogOut,
  Menu,
  Network,
  Pause,
  Play,
  RefreshCw,
  Rocket,
  Server,
  ShieldCheck,
  Sliders,
  X,
} from 'lucide-react'
import {
  api,
  AuthStatus,
  clearConsoleToken,
  ClusterOverview,
  ClusterRuntimeInfo,
  getApiBase,
  getDocsUrl,
  getImplDocsUrl,
  getMetricsUrl,
  getOnboardingDocsUrl,
  setConsoleToken,
  setOnUnauthorized,
} from './api/client'
import { OverviewPage } from './pages/OverviewPage'
import { ToastType } from './utils/labels'
import { LoadingBanner, TopProgressBar } from './components/Loading'

const loadNodesPage = () => import('./pages/NodesPage').then((m) => ({ default: m.NodesPage }))
const loadRulesPage = () => import('./pages/RulesPage').then((m) => ({ default: m.RulesPage }))
const loadWorkbenchPage = () => import('./pages/WorkbenchPage').then((m) => ({ default: m.WorkbenchPage }))
const loadConflictsPage = () => import('./pages/ConflictsPage').then((m) => ({ default: m.ConflictsPage }))
const loadReconcilePage = () => import('./pages/ReconcilePage').then((m) => ({ default: m.ReconcilePage }))
const loadEventsDLQPage = () => import('./pages/EventsDLQPage').then((m) => ({ default: m.EventsDLQPage }))

const NodesPage = React.lazy(loadNodesPage)
const RulesPage = React.lazy(loadRulesPage)
const WorkbenchPage = React.lazy(loadWorkbenchPage)
const ConflictsPage = React.lazy(loadConflictsPage)
const ReconcilePage = React.lazy(loadReconcilePage)
const EventsDLQPage = React.lazy(loadEventsDLQPage)

const TAB_PREFETCHERS: Partial<Record<TabKey, () => Promise<unknown>>> = {
  nodes: loadNodesPage,
  rules: loadRulesPage,
  workbench: loadWorkbenchPage,
  conflicts: loadConflictsPage,
  reconcile: loadReconcilePage,
  events: loadEventsDLQPage,
}

function prefetchTab(key: TabKey) {
  TAB_PREFETCHERS[key]?.().catch(() => {})
}

export type TabKey = 'overview' | 'nodes' | 'rules' | 'workbench' | 'conflicts' | 'reconcile' | 'events'

const VALID_TABS: TabKey[] = ['overview', 'nodes', 'rules', 'workbench', 'conflicts', 'reconcile', 'events']

const NAV_ITEMS: { key: TabKey; label: string; icon: React.ReactNode }[] = [
  { key: 'overview', label: '拓扑与监控大屏', icon: <Network size={16} /> },
  { key: 'nodes', label: '节点与网络配置', icon: <Server size={16} /> },
  { key: 'rules', label: '同步规则与整库管理', icon: <Sliders size={16} /> },
  { key: 'workbench', label: '多节点数据工作台', icon: <Database size={16} /> },
  { key: 'conflicts', label: '冲突仲裁中心', icon: <AlertTriangle size={16} /> },
  { key: 'reconcile', label: '一致性对账与修复', icon: <ShieldCheck size={16} /> },
  { key: 'events', label: '同步流水与异常队列', icon: <FileClock size={16} /> },
]

function inferToastType(msg: string): ToastType {
  if (/失败|错误|无法|异常|阻断/.test(msg)) return 'error'
  if (/漂移|离线|未响应|警告|暂停|忽略/.test(msg)) return 'warning'
  if (/完成|成功|通过|已保存|已更新|已挂载|已同步|已收敛|已移除|已删除|已恢复|已启用|已停用|已清理|已发现|一致/.test(msg)) {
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
  const [overview, setOverview] = useState<ClusterOverview | null>(null)
  const [runtime, setRuntime] = useState<ClusterRuntimeInfo | null>(null)
  const [initialLoading, setInitialLoading] = useState(true)
  const [apiError, setApiError] = useState<string | null>(null)
  const [syncing, setSyncing] = useState(false)
  const [autoRefresh, setAutoRefresh] = useState(true)
  const [mobileMenuOpen, setMobileMenuOpen] = useState(false)
  const [toast, setToast] = useState<{ msg: string; type: ToastType } | null>(null)

  // Optional Control Plane Token Auth state (completely invisible when backend auth_required=false)
  const [authStatus, setAuthStatus] = useState<AuthStatus | null>(null)
  const [authModalOpen, setAuthModalOpen] = useState(false)
  const [tokenInput, setTokenInput] = useState('')
  const [authChecking, setAuthChecking] = useState(false)
  const [authError, setAuthError] = useState<string | null>(null)
  const overviewInFlightRef = useRef(false)
  const prevOverviewJsonRef = useRef('')
  const prevRuntimeJsonRef = useRef('')

  const setTab = useCallback((next: TabKey, context: NavigationContext = {}) => {
    const hash = navigationHash(next, context)
    setLocation({ tab: next, context })
    setMobileMenuOpen(false)
    if (window.location.hash !== hash) window.history.pushState(null, '', hash)
  }, [])

  const handleNavigate = useCallback<Navigate>((t, context) => {
    const next = VALID_TABS.find((value) => value === t)
    if (next) setTab(next, context)
  }, [setTab])

  useEffect(() => {
    const onNav = () => setLocation(readLocation())
    window.addEventListener('hashchange', onNav)
    window.addEventListener('popstate', onNav)
    return () => {
      window.removeEventListener('hashchange', onNav)
      window.removeEventListener('popstate', onNav)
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

  useEffect(() => {
    setOnUnauthorized(() => {
      setAuthStatus((prev) => ({
        auth_required: true,
        authenticated: false,
        role: '',
        version: prev?.version,
      }))
      setAuthModalOpen(true)
    })
    return () => setOnUnauthorized(null)
  }, [])

  const loadOverview = useCallback(async () => {
    if (overviewInFlightRef.current) return
    overviewInFlightRef.current = true
    try {
      const [ov, rt] = await Promise.all([
        api.overview(),
        api.clusterRuntime().catch(() => null),
      ])
      const nextOvJson = JSON.stringify(ov)
      if (nextOvJson !== prevOverviewJsonRef.current) {
        prevOverviewJsonRef.current = nextOvJson
        setOverview(ov)
      }
      if (rt) {
        const nextRtJson = JSON.stringify(rt)
        if (nextRtJson !== prevRuntimeJsonRef.current) {
          prevRuntimeJsonRef.current = nextRtJson
          setRuntime(rt)
        }
      }
      setApiError((prev) => (prev === null ? prev : null))
    } catch (e: unknown) {
      setApiError((e as Error).message || '无法连接集团控制面接口')
    } finally {
      overviewInFlightRef.current = false
      setInitialLoading(false)
    }
  }, [])

  // Check optional auth status once on boot (falls back seamlessly on older backends without /auth/status)
  useEffect(() => {
    let active = true
    api
      .authStatus()
      .then((st) => {
        if (!active) return
        setAuthStatus(st)
        if (st.auth_required && !st.authenticated) {
          setAuthModalOpen(true)
          setInitialLoading(false)
        } else {
          loadOverview()
        }
      })
      .catch(() => {
        if (!active) return
        setAuthStatus({ auth_required: false, authenticated: true, role: 'admin' })
        loadOverview()
      })
    return () => {
      active = false
    }
  }, [loadOverview])

  useEffect(() => {
    if (!autoRefresh) return
    if (authStatus?.auth_required && !authStatus.authenticated) return
    const tick = () => {
      if (typeof document !== 'undefined' && document.hidden) return
      loadOverview()
    }
    const id = setInterval(tick, 3000)
    const onVis = () => {
      if (!document.hidden) loadOverview()
    }
    document.addEventListener('visibilitychange', onVis)
    return () => {
      clearInterval(id)
      document.removeEventListener('visibilitychange', onVis)
    }
  }, [loadOverview, autoRefresh, authStatus])

  const handleTokenLogin = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!tokenInput.trim()) {
      setAuthError('请输入控制面访问令牌（console_token）')
      return
    }
    setAuthChecking(true)
    setAuthError(null)
    setConsoleToken(tokenInput.trim())
    try {
      const st = await api.authStatus()
      setAuthStatus(st)
      if (!st.authenticated) {
        clearConsoleToken()
        setAuthError('令牌无效，请核对节点 YAML 中的 console_token / console_readonly_token')
        return
      }
      setAuthModalOpen(false)
      setTokenInput('')
      setApiError(null)
      notify(st.role === 'readonly' ? '已以只读身份登录控制台' : '管理员令牌验证通过！', 'success')
      loadOverview()
    } catch (err: unknown) {
      clearConsoleToken()
      setAuthError((err as Error).message || '验证失败')
    } finally {
      setAuthChecking(false)
    }
  }

  const handleTokenLogout = () => {
    clearConsoleToken()
    setAuthStatus((prev) => (prev ? { ...prev, authenticated: false, role: '' } : null))
    setAuthModalOpen(true)
    notify('已退出登录，请重新输入访问令牌', 'info')
  }

  const handleSyncNow = async () => {
    setSyncing(true)
    try {
      const res = await api.triggerSync()
      setOverview(res.overview)
      const errKeys = Object.keys(res.errors || {})
      if (errKeys.length > 0) {
        notify(`全树同步已执行，但以下节点暂不可达：${errKeys.join('、')}`, 'warning')
      } else {
        notify('已触发全树双向同步，所有在线节点增量数据已收敛！', 'success')
      }
    } catch (e: unknown) {
      notify(`同步失败：${(e as Error).message}`, 'error')
    } finally {
      setSyncing(false)
    }
  }

  const currentNav = NAV_ITEMS.find((i) => i.key === tab)

  return (
    <div className="app-shell">
      <TopProgressBar active={syncing || initialLoading} />
      {mobileMenuOpen && <div className="sidebar-overlay" onClick={() => setMobileMenuOpen(false)} />}

      <aside className={`sidebar ${mobileMenuOpen ? 'sidebar-open' : ''}`}>
        <div className="sidebar-brand">
          <div className="brand-row">
            <div className="brand-icon">
              <GitBranch size={18} />
            </div>
            <div>
              <div className="brand-title">TreeSync</div>
              <div className="brand-sub">多级树形数据库双向同步平台</div>
            </div>
          </div>
        </div>

        <nav className="nav-list">
          {NAV_ITEMS.map((item) => (
            <button
              key={item.key}
              className={`nav-item ${tab === item.key ? 'active' : ''}`}
              onMouseEnter={() => prefetchTab(item.key)}
              onFocus={() => prefetchTab(item.key)}
              onClick={() => setTab(item.key)}
            >
              <span className="nav-item-left">
                {item.icon}
                <span>{item.label}</span>
              </span>
              {item.key === 'conflicts' && (overview?.pending_conflicts ?? 0) > 0 && (
                <span className="nav-badge warning">{overview?.pending_conflicts}</span>
              )}
              {item.key === 'events' && (overview?.pending_dlq ?? 0) > 0 && (
                <span className="nav-badge danger">{overview?.pending_dlq}</span>
              )}
            </button>
          ))}
        </nav>

        <div className="sidebar-footer">
          <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 5 }}>
            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
              <Activity size={13} color={apiError ? '#ef4444' : '#10b981'} />
              <strong style={{ color: '#e2e8f0' }}>{runtime?.version || authStatus?.version || 'v1.4.0'}</strong>
            </span>
            {runtime && (
              <span
                className={`badge ${runtime.is_leader ? 'badge-green' : 'badge-amber'}`}
                style={{ fontSize: 10.5, padding: '1px 7px' }}
              >
                {runtime.is_leader ? '主节点 Leader' : '热备 Standby'}
              </span>
            )}
          </div>
          <div style={{ fontSize: 11.5 }}>
            配置 v{overview?.config_version ?? 1} · {overview?.online_nodes ?? 0}/{overview?.total_nodes ?? 0} 节点在线
          </div>
          {runtime && (
            <div style={{ fontSize: 11, color: '#64748b', marginTop: 3 }}>
              托管表 {runtime.active_synced_tables.length} 张 · 熔断 {runtime.open_peers.length} 路
            </div>
          )}
        </div>
      </aside>

      <div className="main-area">
        <header className="topbar">
          <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
            <button
              className="icon-btn mobile-menu-btn"
              onClick={() => setMobileMenuOpen((v) => !v)}
              aria-label="展开导航菜单"
            >
              <Menu size={18} />
            </button>
            <div className="topbar-title">{currentNav?.label}</div>
          </div>
          <div className="topbar-actions" style={{ flexWrap: 'wrap' }}>
            {overview?.failover_active && <span className="badge badge-amber">容灾直连旁路激活中</span>}
            <button
              type="button"
              className={`status-pill ${
                apiError ? 'status-pill-error' : autoRefresh ? 'status-pill-live' : 'status-pill-paused'
              }`}
              style={{ cursor: 'pointer' }}
              title={autoRefresh ? '点击暂停 3 秒自动刷新' : '点击恢复 3 秒自动刷新'}
              onClick={() => setAutoRefresh((v) => !v)}
            >
              {apiError ? (
                <>连接断开</>
              ) : autoRefresh ? (
                <>
                  <span className="pulse-dot" />
                  <span>实时监控中</span>
                  <Pause size={11} />
                </>
              ) : (
                <>
                  <Play size={11} />
                  <span>已暂停自动刷新</span>
                </>
              )}
            </button>
            <a className="btn btn-sm" href={getDocsUrl()} target="_blank" rel="noreferrer">
              <BookOpen size={13} /> 使用文档
            </a>
            <a className="btn btn-sm" href={getOnboardingDocsUrl()} target="_blank" rel="noreferrer">
              <Rocket size={13} /> 上线指南
            </a>
            <a className="btn btn-sm" href={getImplDocsUrl()} target="_blank" rel="noreferrer">
              <Cpu size={13} /> 实现原理
            </a>
            <a className="btn btn-sm" href={getMetricsUrl()} target="_blank" rel="noreferrer">
              监控指标
            </a>
            {authStatus?.auth_required && authStatus.authenticated && (
              <button
                type="button"
                className="btn btn-sm"
                title="退出当前控制面访问令牌"
                onClick={handleTokenLogout}
              >
                <KeyRound size={12} />
                {authStatus.role === 'readonly' ? '只读令牌' : '管理员'}
                <LogOut size={12} />
              </button>
            )}
            <button className="btn btn-primary btn-sm" disabled={syncing} onClick={handleSyncNow}>
              <RefreshCw size={13} className={syncing ? 'spin' : ''} /> {syncing ? '全树同步中...' : '立即全树同步'}
            </button>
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
                  <strong>暂时无法连接集团控制面服务：</strong>
                  {apiError}
                </div>
                <button className="btn btn-sm" onClick={loadOverview}>
                  <RefreshCw size={12} /> 立即重连
                </button>
              </div>
              <div style={{ fontSize: 12 }}>
                排查步骤：① 确认集团控制面已启动（<strong>控制面默认端口为 <code>27320</code></strong>，请勿误填数据面端口{' '}
                <code>27310</code>）；② 当前前端接口地址为 <code>{getApiBase() || '同源 /api 代理'}</code>，前后端分端口部署请检查{' '}
                <code>config.js</code> 中的 <code>apiBase</code> 或 Nginx 反代规则。
              </div>
            </div>
          )}

          <Suspense fallback={<LoadingBanner text="正在加载页面模块..." />}>
            {tab === 'overview' && (
              <OverviewPage
                overview={overview}
                runtime={runtime}
                onRefresh={loadOverview}
                notify={notify}
                onNavigate={handleNavigate}
              />
            )}
            {tab === 'nodes' && (
              <NodesPage
                overview={overview}
                runtime={runtime}
                onRefresh={loadOverview}
                notify={notify}
              />
            )}
            {tab === 'rules' && <RulesPage onRefresh={loadOverview} notify={notify} />}
            {tab === 'workbench' && (
              <WorkbenchPage
                onRefresh={loadOverview}
                notify={notify}
                onNavigate={handleNavigate}
              />
            )}
            {tab === 'conflicts' && <ConflictsPage key={pageKey} context={context} onRefresh={loadOverview} notify={notify} />}
            {tab === 'reconcile' && <ReconcilePage key={pageKey} context={context} runtime={runtime} onRefresh={loadOverview} notify={notify} />}
            {tab === 'events' && <EventsDLQPage key={pageKey} context={context} onNavigate={handleNavigate} onRefresh={loadOverview} notify={notify} />}
          </Suspense>
        </main>
      </div>

      {authModalOpen && (
        <div
          style={{
            position: 'fixed',
            inset: 0,
            background: 'rgba(15, 23, 42, 0.55)',
            zIndex: 9999,
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            padding: 20,
          }}
        >
          <form
            onSubmit={handleTokenLogin}
            style={{
              width: '100%',
              maxWidth: 420,
              background: '#fff',
              borderRadius: 12,
              padding: 24,
              boxShadow: '0 20px 50px rgba(15, 23, 42, 0.25)',
            }}
          >
            <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 10 }}>
              <div className="brand-icon" style={{ width: 34, height: 34 }}>
                <KeyRound size={17} />
              </div>
              <div>
                <div style={{ fontWeight: 700, fontSize: 16 }}>TreeSync 控制台访问认证</div>
                <div style={{ fontSize: 12, color: '#64748b' }}>当前控制面已启用 Bearer Token 保护</div>
              </div>
            </div>
            <p style={{ fontSize: 12.5, color: '#475569', lineHeight: 1.6, margin: '8px 0 14px' }}>
              请输入节点 YAML 中配置的 <code>console_token</code>（管理员）或 <code>console_readonly_token</code>（只读监控）。令牌仅保存在当前浏览器会话（sessionStorage）中。
            </p>
            <div className="field" style={{ marginBottom: 12 }}>
              <label>访问令牌（Token）</label>
              <input
                className="input"
                type="password"
                autoFocus
                placeholder="粘贴 console_token..."
                value={tokenInput}
                onChange={(e) => setTokenInput(e.target.value)}
              />
            </div>
            {authError && (
              <div className="banner banner-danger" style={{ marginBottom: 12, fontSize: 12.5 }}>
                {authError}
              </div>
            )}
            <div style={{ display: 'flex', justifyContent: 'flex-end', gap: 8 }}>
              <button type="submit" className="btn btn-primary" disabled={authChecking}>
                {authChecking ? '验证中...' : '验证并进入控制台'}
              </button>
            </div>
          </form>
        </div>
      )}

      {toast && (
        <div className={`toast toast-${toast.type}`}>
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
      )}
    </div>
  )
}
