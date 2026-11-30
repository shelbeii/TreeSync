import React, { useCallback, useEffect, useState } from 'react'
import {
  Activity,
  AlertTriangle,
  BookOpen,
  Database,
  FileClock,
  GitBranch,
  Network,
  RefreshCw,
  Server,
  ShieldCheck,
  Sliders,
} from 'lucide-react'
import { api, ClusterOverview, getApiBase, getDocsUrl, getMetricsUrl } from './api/client'
import { OverviewPage } from './pages/OverviewPage'
import { NodesPage } from './pages/NodesPage'
import { RulesPage } from './pages/RulesPage'
import { WorkbenchPage } from './pages/WorkbenchPage'
import { ConflictsPage } from './pages/ConflictsPage'
import { ReconcilePage } from './pages/ReconcilePage'
import { EventsDLQPage } from './pages/EventsDLQPage'
import { ToastType } from './utils/labels'

export type TabKey = 'overview' | 'nodes' | 'rules' | 'workbench' | 'conflicts' | 'reconcile' | 'events'

const NAV_ITEMS: { key: TabKey; label: string; icon: React.ReactNode }[] = [
  { key: 'overview', label: '拓扑与监控大屏', icon: <Network size={16} /> },
  { key: 'nodes', label: '节点与网络配置', icon: <Server size={16} /> },
  { key: 'rules', label: '选择性同步规则', icon: <Sliders size={16} /> },
  { key: 'workbench', label: '多节点数据工作台', icon: <Database size={16} /> },
  { key: 'conflicts', label: '冲突仲裁中心', icon: <AlertTriangle size={16} /> },
  { key: 'reconcile', label: '一致性对账修复', icon: <ShieldCheck size={16} /> },
  { key: 'events', label: '同步流水与异常队列', icon: <FileClock size={16} /> },
]

function inferToastType(msg: string): ToastType {
  if (/失败|错误|无法|异常|阻断/.test(msg)) return 'error'
  if (/漂移|离线|未响应|警告|暂停/.test(msg)) return 'warning'
  if (/完成|成功|通过|已保存|已更新|已挂载|已同步|已收敛|已移除|已删除|已恢复|已启用|已停用/.test(msg)) {
    return 'success'
  }
  return 'info'
}

export default function App() {
  const [tab, setTab] = useState<TabKey>('overview')
  const [overview, setOverview] = useState<ClusterOverview | null>(null)
  const [apiError, setApiError] = useState<string | null>(null)
  const [syncing, setSyncing] = useState(false)
  const [toast, setToast] = useState<{ msg: string; type: ToastType } | null>(null)

  const notify = useCallback((msg: string, type?: ToastType) => {
    setToast({ msg, type: type || inferToastType(msg) })
  }, [])

  useEffect(() => {
    if (!toast) return
    const timer = setTimeout(() => setToast(null), 5000)
    return () => clearTimeout(timer)
  }, [toast])

  const loadOverview = useCallback(async () => {
    try {
      const data = await api.overview()
      setOverview(data)
      setApiError(null)
    } catch (e: unknown) {
      setApiError((e as Error).message || '无法连接集团控制面接口')
    }
  }, [])

  useEffect(() => {
    loadOverview()
    const id = setInterval(loadOverview, 3000)
    return () => clearInterval(id)
  }, [loadOverview])

  const handleSyncNow = async () => {
    setSyncing(true)
    try {
      const res = await api.triggerSync()
      setOverview(res.overview)
      notify('已触发全树双向同步，所有在线节点增量数据已收敛！', 'success')
    } catch (e: unknown) {
      notify(`同步失败：${(e as Error).message}`, 'error')
    } finally {
      setSyncing(false)
    }
  }

  const currentNav = NAV_ITEMS.find((i) => i.key === tab)

  return (
    <div className="app-shell">
      <aside className="sidebar">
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
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginBottom: 4 }}>
            <Activity size={13} color="#10b981" />
            <span>开源版 v1.0.0</span>
          </div>
          <div>
            配置版本 v{overview?.config_version ?? 1} · {overview?.online_nodes ?? 0}/{overview?.total_nodes ?? 0} 节点在线
          </div>
        </div>
      </aside>

      <div className="main-area">
        <header className="topbar">
          <div className="topbar-title">{currentNav?.label}</div>
          <div className="topbar-actions">
            {overview?.failover_active && <span className="badge badge-amber">容灾直连旁路激活中</span>}
            <a className="btn btn-sm" href={getDocsUrl()} target="_blank" rel="noreferrer">
              <BookOpen size={13} /> 使用文档
            </a>
            <a className="btn btn-sm" href={getMetricsUrl()} target="_blank" rel="noreferrer">
              监控指标
            </a>
            <button className="btn btn-primary btn-sm" disabled={syncing} onClick={handleSyncNow}>
              <RefreshCw size={13} /> 立即全树同步
            </button>
          </div>
        </header>

        <main className="page-content">
          {apiError && (
            <div className="banner banner-danger" style={{ marginBottom: 14, alignItems: 'flex-start', flexDirection: 'column', gap: 6 }}>
              <div>
                <strong>暂时无法连接集团后端服务：</strong>
                {apiError}
              </div>
              <div style={{ fontSize: 12 }}>
                排查步骤：① 确认集团后端服务已启动（默认端口 <code>27320</code>）；② 当前前端接口地址为{' '}
                <code>{getApiBase() || '同源 /api 代理'}</code>，如前后端分端口独立部署，请检查站点根目录{' '}
                <code>config.js</code> 中的 <code>apiBase</code> 或 Nginx 反代规则。
              </div>
            </div>
          )}

          {tab === 'overview' && (
            <OverviewPage
              overview={overview}
              onRefresh={loadOverview}
              notify={notify}
              onNavigate={(t) => setTab(t as TabKey)}
            />
          )}
          {tab === 'nodes' && <NodesPage onRefresh={loadOverview} notify={notify} />}
          {tab === 'rules' && <RulesPage onRefresh={loadOverview} notify={notify} />}
          {tab === 'workbench' && (
            <WorkbenchPage
              onRefresh={loadOverview}
              notify={notify}
              onNavigate={(t) => setTab(t as TabKey)}
            />
          )}
          {tab === 'conflicts' && <ConflictsPage onRefresh={loadOverview} notify={notify} />}
          {tab === 'reconcile' && <ReconcilePage onRefresh={loadOverview} notify={notify} />}
          {tab === 'events' && <EventsDLQPage onRefresh={loadOverview} notify={notify} />}
        </main>
      </div>

      {toast && <div className={`toast toast-${toast.type}`}>{toast.msg}</div>}
    </div>
  )
}
