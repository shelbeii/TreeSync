import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import {
  HelpCircle,
  KeyRound,
  LockOpen,
  Plus,
  RefreshCw,
  Search,
  Shield,
  ShieldAlert,
  UserCheck,
  UserCog,
  Users,
} from 'lucide-react'
import { api, ConsoleUser, UserRole } from '../api/client'
import { HoverTip } from '../components/HoverTip'
import { ConfirmDialog, ConfirmOptions, Modal } from '../components/Modal'
import { LoadingBanner } from '../components/Loading'
import { ThemeSelect } from '../components/ThemeSelect'
import { formatIsoTime, ToastType } from '../utils/labels'

interface UsersPageProps {
  currentUser: ConsoleUser | null
  onCurrentUserUpdated?: (user: ConsoleUser) => void
  notify: (msg: string, type?: ToastType) => void
}

const ROLE_OPTIONS: { value: UserRole; label: string; desc: string }[] = [
  { value: 'admin', label: '系统管理员', desc: '拥有全站集群运维权限与独占用户权限管理能力' },
  { value: 'operator', label: '运维操作员', desc: '可执行节点/规则/同步/工作台/仲裁/对账操作，不可管理用户' },
  { value: 'viewer', label: '只读观察员', desc: '仅可查看拓扑、状态与列表，不可修改配置、执行同步或查看对账明细' },
]

function roleLabel(role: UserRole): string {
  return ROLE_OPTIONS.find((r) => r.value === role)?.label || role
}

function roleBadgeClass(role: UserRole): string {
  switch (role) {
    case 'admin':
      return 'badge-admin'
    case 'operator':
      return 'badge-blue'
    default:
      return 'badge-slate'
  }
}

function formatTime(iso?: string): string {
  if (!iso) return '—'
  const formatted = formatIsoTime(iso)
  return formatted === '-' ? '—' : formatted
}

export const UsersPage: React.FC<UsersPageProps> = ({ currentUser, onCurrentUserUpdated, notify }) => {
  const [users, setUsers] = useState<ConsoleUser[]>([])
  const [summaryUsers, setSummaryUsers] = useState<ConsoleUser[]>([])
  const [loading, setLoading] = useState(true)
  const [dataSeq, setDataSeq] = useState(0)
  const [query, setQuery] = useState('')
  const [debouncedQuery, setDebouncedQuery] = useState('')
  const [roleFilter, setRoleFilter] = useState<'all' | UserRole>('all')
  const [busyIds, setBusyIds] = useState<Record<string, boolean>>({})
  const reqSeqRef = useRef(0)

  useEffect(() => {
    return () => {
      reqSeqRef.current += 1
    }
  }, [])

  const setRowBusy = (id: string, active: boolean) => {
    setBusyIds((prev) => {
      if (active) return { ...prev, [id]: true }
      if (!prev[id]) return prev
      const next = { ...prev }
      delete next[id]
      return next
    })
  }

  const validateClientPassword = (pwd: string): string | null => {
    if (Array.from(pwd).length < 8) return '密码长度至少为 8 个字符'
    if (new TextEncoder().encode(pwd).length > 72) return '密码 UTF-8 字节长度不能超过 72 字节（bcrypt 限制）'
    return null
  }

  useEffect(() => {
    const t = window.setTimeout(() => setDebouncedQuery(query.trim()), 260)
    return () => window.clearTimeout(t)
  }, [query])

  // Modals
  const [createOpen, setCreateOpen] = useState(false)
  const [createForm, setCreateForm] = useState({
    username: '',
    display_name: '',
    password: '',
    role: 'operator' as UserRole,
  })
  const [createBusy, setCreateBusy] = useState(false)
  const [createError, setCreateError] = useState('')

  const [editTarget, setEditTarget] = useState<ConsoleUser | null>(null)
  const [editForm, setEditForm] = useState({ display_name: '', role: 'viewer' as UserRole })
  const [editBusy, setEditBusy] = useState(false)
  const [editError, setEditError] = useState('')

  const [resetTarget, setResetTarget] = useState<ConsoleUser | null>(null)
  const [resetPassword, setResetPassword] = useState('')
  const [resetBusy, setResetBusy] = useState(false)
  const [resetError, setResetError] = useState('')

  const [confirmState, setConfirmState] = useState<{
    options: ConfirmOptions
    action: () => Promise<void>
  } | null>(null)
  const [confirmBusy, setConfirmBusy] = useState(false)

  const loadUsers = useCallback(async () => {
    const seq = ++reqSeqRef.current
    setLoading(true)
    try {
      const res = await api.listUsers()
      if (seq !== reqSeqRef.current) return
      const all = res.users || []
      setSummaryUsers(all)
      setDataSeq((n) => n + 1)
    } catch (err) {
      if (seq === reqSeqRef.current) {
        notify(err instanceof Error ? err.message : '加载用户列表失败', 'error')
      }
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false)
      }
    }
  }, [notify])

  useEffect(() => {
    void loadUsers()
  }, [loadUsers])

  const filteredUsers = useMemo(() => {
    const q = debouncedQuery.toLowerCase()
    return summaryUsers.filter((u) => {
      if (roleFilter !== 'all' && u.role !== roleFilter) return false
      if (!q) return true
      return (
        u.username.toLowerCase().includes(q) ||
        (u.display_name || '').toLowerCase().includes(q) ||
        u.id.toLowerCase().includes(q)
      )
    })
  }, [summaryUsers, debouncedQuery, roleFilter])

  useEffect(() => {
    setUsers(filteredUsers)
  }, [filteredUsers])

  const stats = useMemo(() => {
    let enabled = 0
    let admins = 0
    let attention = 0
    for (const u of summaryUsers) {
      if (u.enabled) enabled++
      if (u.role === 'admin' && u.enabled) admins++
      if (u.locked || u.must_change_password) attention++
    }
    return { total: summaryUsers.length, enabled, admins, attention }
  }, [summaryUsers])

  const openCreateModal = () => {
    setCreateForm({ username: '', display_name: '', password: '', role: 'operator' })
    setCreateError('')
    setCreateOpen(true)
  }

  const handleCreateSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (createBusy) return
    setCreateError('')
    const uname = createForm.username.trim()
    if (!uname) {
      setCreateError('请输入用户名（3~64 位字母、数字或 . _ -）')
      return
    }
    const pwdErr = validateClientPassword(createForm.password)
    if (pwdErr) {
      setCreateError(pwdErr)
      return
    }
    setCreateBusy(true)
    try {
      await api.createUser({
        username: uname,
        display_name: createForm.display_name.trim(),
        password: createForm.password,
        role: createForm.role,
        enabled: true,
      })
      notify(`用户「${uname}」已创建，首次登录需修改初始密码`, 'success')
      setCreateOpen(false)
      await loadUsers()
    } catch (err) {
      setCreateError(err instanceof Error ? err.message : '创建用户失败')
    } finally {
      setCreateBusy(false)
    }
  }

  const openEditModal = (u: ConsoleUser) => {
    setEditTarget(u)
    setEditForm({ display_name: u.display_name || '', role: u.role })
    setEditError('')
  }

  const handleEditSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!editTarget || editBusy) return
    setEditBusy(true)
    setEditError('')
    try {
      const res = await api.updateUser(editTarget.id, {
        display_name: editForm.display_name.trim(),
        role: editForm.role,
      })
      if (currentUser && res.user && res.user.id === currentUser.id) {
        onCurrentUserUpdated?.(res.user)
      }
      notify(`已更新用户「${editTarget.username}」的信息与角色`, 'success')
      setEditTarget(null)
      await loadUsers()
    } catch (err) {
      setEditError(err instanceof Error ? err.message : '更新用户失败')
    } finally {
      setEditBusy(false)
    }
  }

  const openResetModal = (u: ConsoleUser) => {
    if (currentUser && u.id === currentUser.id) {
      notify('修改当前登录账号密码请点击左侧边栏底部账号栏的「修改个人密码」按钮', 'info')
      return
    }
    setResetTarget(u)
    setResetPassword('')
    setResetError('')
  }

  const handleResetSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!resetTarget || resetBusy) return
    const pwdErr = validateClientPassword(resetPassword)
    if (pwdErr) {
      setResetError(pwdErr)
      return
    }
    setResetBusy(true)
    setResetError('')
    try {
      await api.resetUserPassword(resetTarget.id, resetPassword)
      notify(`已重置「${resetTarget.username}」的密码，该用户已下线且下次登录需改密`, 'success')
      setResetTarget(null)
      await loadUsers()
    } catch (err) {
      setResetError(err instanceof Error ? err.message : '重置密码失败')
    } finally {
      setResetBusy(false)
    }
  }

  const requestToggleEnabled = (u: ConsoleUser) => {
    const next = !u.enabled
    if (!next) {
      setConfirmState({
        options: {
          title: `确认禁用账号「${u.username}」？`,
          message: '禁用后该账号所有在线会话将立即失效，且无法再次登录控制台。',
          confirmText: '确认禁用',
          tone: 'danger',
        },
        action: async () => {
          await api.updateUser(u.id, { enabled: false })
          notify(`已禁用账号「${u.username}」`, 'success')
          await loadUsers()
        },
      })
      return
    }
    void (async () => {
      setRowBusy(u.id, true)
      try {
        await api.updateUser(u.id, { enabled: true })
        notify(`已启用账号「${u.username}」`, 'success')
        await loadUsers()
      } catch (err) {
        notify(err instanceof Error ? err.message : '启用失败', 'error')
      } finally {
        setRowBusy(u.id, false)
      }
    })()
  }

  const handleUnlock = async (u: ConsoleUser) => {
    setRowBusy(u.id, true)
    try {
      await api.unlockUser(u.id)
      notify(`已解除账号「${u.username}」的登录锁定`, 'success')
      await loadUsers()
    } catch (err) {
      notify(err instanceof Error ? err.message : '解锁失败', 'error')
    } finally {
      setRowBusy(u.id, false)
    }
  }

  const requestDeleteUser = (u: ConsoleUser) => {
    setConfirmState({
      options: {
        title: `确认永久删除用户「${u.username}」？`,
        message: '删除后将同步清除该账号的全部登录会话且不可撤销。系统将始终保护最后一个启用状态的管理员账号。',
        confirmText: '确认删除',
        tone: 'danger',
      },
      action: async () => {
        await api.deleteUser(u.id)
        notify(`已删除用户「${u.username}」`, 'success')
        await loadUsers()
      },
    })
  }

  const runConfirmed = async () => {
    if (!confirmState) return
    setConfirmBusy(true)
    try {
      await confirmState.action()
      setConfirmState(null)
    } catch (err) {
      notify(err instanceof Error ? err.message : '操作失败', 'error')
    } finally {
      setConfirmBusy(false)
    }
  }

  return (
    <div>
      <div className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-label">
            <span>账号总数</span>
            <Users size={15} color="var(--cyan)" />
          </div>
          <div className="kpi-value">{stats.total}</div>
          <div className="kpi-sub">边车库持久化用户</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">
            <span>启用中账号</span>
            <UserCheck size={15} color="var(--success)" />
          </div>
          <div className="kpi-value" style={{ color: 'var(--success)' }}>
            {stats.enabled}
          </div>
          <div className="kpi-sub">当前允许登录控制台</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">
            <span>系统管理员</span>
            <Shield size={15} color="var(--primary-bright)" />
          </div>
          <div className="kpi-value" style={{ color: 'var(--cyan)' }}>
            {stats.admins}
          </div>
          <div className="kpi-sub">至少保留 1 位启用管理员</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">
            <span>待改密 / 已锁定</span>
            <ShieldAlert size={15} color={stats.attention > 0 ? 'var(--warning)' : 'var(--text-muted)'} />
          </div>
          <div className="kpi-value" style={{ color: stats.attention > 0 ? 'var(--warning)' : 'var(--text-primary)' }}>
            {stats.attention}
          </div>
          <div className="kpi-sub">连续错密 5 次自动锁定 15 分钟</div>
        </div>
      </div>

      <section className="card">
        <div className="card-header">
          <div className="card-title">
            <Users size={17} color="var(--cyan)" />
            <span>用户与账号权限清单 ({users.length} 人)</span>
            <HoverTip
              preferPlacement="bottom"
              maxWidth={380}
              content={
                <div className="tip-card">
                  <div className="tip-card-title">边车库统一账号与权限治理</div>
                  <p className="tip-card-desc">
                    所有账号与持久化会话均存储在控制面节点边车库的 <code>_sync_users</code> / <code>_sync_sessions</code> 表中，与业务表严格隔离。仅系统管理员（admin）有权管理用户；变更角色、禁用或重置密码将立即吊销目标用户的全部活跃会话。
                  </p>
                </div>
              }
            >
              <span className="title-help-btn" aria-label="权限治理说明">
                <HelpCircle size={12} />
              </span>
            </HoverTip>
          </div>

          <div className="card-toolbar">
            <div className="search-box">
              <Search size={14} />
              <input
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="搜索用户名或显示名..."
              />
            </div>
            <div className="segmented" role="tablist" aria-label="按角色筛选">
              {(
                [
                  { key: 'all', label: '全部角色' },
                  { key: 'admin', label: '管理员' },
                  { key: 'operator', label: '运维操作员' },
                  { key: 'viewer', label: '只读观察员' },
                ] as const
              ).map((item) => (
                <button
                  key={item.key}
                  type="button"
                  role="tab"
                  aria-selected={roleFilter === item.key}
                  className={`segmented-btn ${roleFilter === item.key ? 'active' : ''}`}
                  onClick={() => setRoleFilter(item.key)}
                >
                  {item.label}
                </button>
              ))}
            </div>
            <button type="button" className="btn btn-sm" onClick={() => void loadUsers()} disabled={loading}>
              <RefreshCw size={13} className={loading ? 'spin' : ''} /> 刷新
            </button>
            <button type="button" className="btn btn-primary btn-sm" onClick={openCreateModal}>
              <Plus size={14} /> 新建用户
            </button>
          </div>
        </div>

        <div className="table-wrap">
          {loading && users.length === 0 ? (
            <LoadingBanner text="正在加载边车库用户列表..." />
          ) : (
            <table>
              <thead>
                <tr>
                  <th>用户名 / 标识</th>
                  <th>显示名称</th>
                  <th>角色权限</th>
                  <th>账号状态</th>
                  <th>最近登录</th>
                  <th>创建时间</th>
                  <th className="col-actions">操作</th>
                </tr>
              </thead>
              <tbody
                key={`users-${dataSeq}`}
                className={loading ? 'data-loading-dim' : 'data-fade-in-flat'}
              >
                {users.length === 0 ? (
                  <tr>
                    <td colSpan={7} style={{ textAlign: 'center', padding: 36, color: 'var(--text-muted)' }}>
                      暂无匹配的用户记录
                    </td>
                  </tr>
                ) : (
                  users.map((u) => {
                    const isSelf = currentUser?.id === u.id
                    const isBusy = Boolean(busyIds[u.id])
                    return (
                      <tr key={u.id}>
                        <td>
                          <div style={{ display: 'flex', alignItems: 'center', gap: 7, flexWrap: 'wrap' }}>
                            <strong style={{ color: 'var(--text-primary)' }}>{u.username}</strong>
                            {isSelf && <span className="badge badge-cyan">当前账号</span>}
                            {u.must_change_password && <span className="badge badge-amber">待改密</span>}
                          </div>
                        </td>
                        <td>{u.display_name || <span style={{ color: 'var(--text-muted)' }}>—</span>}</td>
                        <td className="cell-nowrap">
                          <span className={`badge ${roleBadgeClass(u.role)}`}>{roleLabel(u.role)}</span>
                        </td>
                        <td className="cell-nowrap">
                          <div style={{ display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' }}>
                            <span className={`badge ${u.enabled ? 'badge-green' : 'badge-slate'}`}>
                              {u.enabled ? '启用' : '已禁用'}
                            </span>
                            {u.locked && (
                              <span className="badge badge-red" title={u.locked_until ? `锁定至 ${formatTime(u.locked_until)}` : undefined}>
                                已锁定
                              </span>
                            )}
                          </div>
                        </td>
                        <td className="mono cell-nowrap" style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                          {formatTime(u.last_login_at)}
                        </td>
                        <td className="mono cell-nowrap" style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
                          {formatTime(u.created_at)}
                        </td>
                        <td className="col-actions">
                          <div className="row-actions">
                            <button
                              type="button"
                              className="btn btn-sm"
                              disabled={isBusy}
                              onClick={() => openEditModal(u)}
                            >
                              <UserCog size={12} /> 编辑
                            </button>
                            <button
                              type="button"
                              className="btn btn-sm"
                              disabled={isBusy}
                              onClick={() => openResetModal(u)}
                            >
                              <KeyRound size={12} /> 重置密码
                            </button>
                            {u.locked && (
                              <button
                                type="button"
                                className="btn btn-sm btn-primary"
                                disabled={isBusy}
                                onClick={() => void handleUnlock(u)}
                              >
                                <LockOpen size={12} /> 解锁
                              </button>
                            )}
                            <button
                              type="button"
                              className="btn btn-sm"
                              disabled={isBusy || isSelf}
                              title={isSelf ? '不能禁用当前登录账号自身' : undefined}
                              onClick={() => requestToggleEnabled(u)}
                            >
                              {u.enabled ? '禁用' : '启用'}
                            </button>
                            <button
                              type="button"
                              className="btn btn-sm btn-danger"
                              disabled={isBusy || isSelf}
                              title={isSelf ? '不能删除当前登录账号自身' : undefined}
                              onClick={() => requestDeleteUser(u)}
                            >
                              删除
                            </button>
                          </div>
                        </td>
                      </tr>
                    )
                  })
                )}
              </tbody>
            </table>
          )}
        </div>
      </section>

      {/* Create User Modal */}
      <Modal
        open={createOpen}
        onClose={createBusy ? () => {} : () => setCreateOpen(false)}
        closeDisabled={createBusy}
        title="新建控制台用户"
        subtitle="新账号写入边车库 _sync_users，首次登录将强制修改初始密码"
        width={480}
        footer={
          <>
            <button type="button" className="btn" onClick={() => setCreateOpen(false)} disabled={createBusy}>
              取消
            </button>
            <button type="submit" form="create-user-form" className="btn btn-primary" disabled={createBusy}>
              {createBusy ? '创建中…' : '确认创建'}
            </button>
          </>
        }
      >
        <form id="create-user-form" onSubmit={handleCreateSubmit} style={{ display: 'grid', gap: 13 }}>
          <div className="field">
            <label>用户名 *</label>
            <input
              className="input"
              value={createForm.username}
              onChange={(e) => setCreateForm((f) => ({ ...f, username: e.target.value }))}
              placeholder="3~64 位字母、数字或 . _ -（自动转小写）"
              disabled={createBusy}
              autoFocus
            />
          </div>
          <div className="field">
            <label>显示名称</label>
            <input
              className="input"
              value={createForm.display_name}
              onChange={(e) => setCreateForm((f) => ({ ...f, display_name: e.target.value }))}
              placeholder="例如：华东区运维负责人"
              disabled={createBusy}
            />
          </div>
          <div className="field">
            <label>初始密码 *（至少 8 位）</label>
            <input
              className="input"
              type="password"
              autoComplete="new-password"
              value={createForm.password}
              onChange={(e) => setCreateForm((f) => ({ ...f, password: e.target.value }))}
              placeholder="设置临时初始密码"
              disabled={createBusy}
            />
          </div>
          <div className="field">
            <label>角色权限 *</label>
            <ThemeSelect
              className="select"
              value={createForm.role}
              onChange={(e) => setCreateForm((f) => ({ ...f, role: e.target.value as UserRole }))}
              disabled={createBusy}
            >
              {ROLE_OPTIONS.map((r) => (
                <option key={r.value} value={r.value}>
                  {r.label}（{r.value}）
                </option>
              ))}
            </ThemeSelect>
            <span style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 3 }}>
              {ROLE_OPTIONS.find((r) => r.value === createForm.role)?.desc}
            </span>
          </div>
          {createError && <div className="banner banner-danger" style={{ marginBottom: 0 }}>{createError}</div>}
        </form>
      </Modal>

      {/* Edit User Modal */}
      <Modal
        open={Boolean(editTarget)}
        onClose={editBusy ? () => {} : () => setEditTarget(null)}
        closeDisabled={editBusy}
        title={`编辑用户：${editTarget?.username || ''}`}
        subtitle="若变更用户角色，目标账号现有登录会话将立即失效以强制刷新权限"
        width={460}
        footer={
          <>
            <button type="button" className="btn" onClick={() => setEditTarget(null)} disabled={editBusy}>
              取消
            </button>
            <button type="submit" form="edit-user-form" className="btn btn-primary" disabled={editBusy}>
              {editBusy ? '保存中…' : '保存变更'}
            </button>
          </>
        }
      >
        <form id="edit-user-form" onSubmit={handleEditSubmit} style={{ display: 'grid', gap: 13 }}>
          <div className="field">
            <label>显示名称</label>
            <input
              className="input"
              value={editForm.display_name}
              onChange={(e) => setEditForm((f) => ({ ...f, display_name: e.target.value }))}
              placeholder="输入显示名称"
              disabled={editBusy}
            />
          </div>
          <div className="field">
            <label>角色权限</label>
            <ThemeSelect
              className="select"
              value={editForm.role}
              onChange={(e) => setEditForm((f) => ({ ...f, role: e.target.value as UserRole }))}
              disabled={editBusy || editTarget?.id === currentUser?.id}
            >
              {ROLE_OPTIONS.map((r) => (
                <option key={r.value} value={r.value}>
                  {r.label}（{r.value}）
                </option>
              ))}
            </ThemeSelect>
            <span style={{ fontSize: 11.5, color: 'var(--text-muted)', marginTop: 3 }}>
              {editTarget?.id === currentUser?.id
                ? '为防止误操作失权，当前登录账号不可自行撤销管理员角色。'
                : ROLE_OPTIONS.find((r) => r.value === editForm.role)?.desc}
            </span>
          </div>
          {editError && <div className="banner banner-danger" style={{ marginBottom: 0 }}>{editError}</div>}
        </form>
      </Modal>

      {/* Reset Password Modal */}
      <Modal
        open={Boolean(resetTarget)}
        onClose={resetBusy ? () => {} : () => setResetTarget(null)}
        closeDisabled={resetBusy}
        title={`重置密码：${resetTarget?.username || ''}`}
        subtitle="重置后立即解除锁定、吊销全部在线会话，并要求用户下次登录时设置新密码"
        width={440}
        footer={
          <>
            <button type="button" className="btn" onClick={() => setResetTarget(null)} disabled={resetBusy}>
              取消
            </button>
            <button type="submit" form="reset-user-pwd-form" className="btn btn-primary" disabled={resetBusy}>
              {resetBusy ? '重置中…' : '确认重置'}
            </button>
          </>
        }
      >
        <form id="reset-user-pwd-form" onSubmit={handleResetSubmit} style={{ display: 'grid', gap: 13 }}>
          <div className="field">
            <label>新临时密码 *（至少 8 位）</label>
            <input
              className="input"
              type="password"
              autoComplete="new-password"
              value={resetPassword}
              onChange={(e) => setResetPassword(e.target.value)}
              placeholder="输入新密码"
              disabled={resetBusy}
              autoFocus
            />
          </div>
          {resetError && <div className="banner banner-danger" style={{ marginBottom: 0 }}>{resetError}</div>}
        </form>
      </Modal>

      <ConfirmDialog
        open={Boolean(confirmState)}
        options={confirmState?.options ?? null}
        busy={confirmBusy}
        onCancel={() => setConfirmState(null)}
        onConfirm={() => void runConfirmed()}
      />
    </div>
  )
}
