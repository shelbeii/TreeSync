import React, { useState } from 'react'
import { KeyRound, LogOut } from 'lucide-react'
import { api, ConsoleUser } from '../api/client'

interface ChangePasswordPageProps {
  user: ConsoleUser
  onChanged: (user: ConsoleUser) => void
  onLogout: () => Promise<void>
}

export const ChangePasswordPage: React.FC<ChangePasswordPageProps> = ({ user, onChanged, onLogout }) => {
  const [current, setCurrent] = useState('')
  const [next, setNext] = useState('')
  const [confirmValue, setConfirmValue] = useState('')
  const [show, setShow] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [loggingOut, setLoggingOut] = useState(false)
  const [error, setError] = useState('')
  const busy = submitting || loggingOut

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (busy) return
    setError('')
    if (!current || !next || !confirmValue) {
      setError('请完整填写所有密码项')
      return
    }
    if (next !== confirmValue) {
      setError('两次输入的新密码不一致')
      return
    }
    if (Array.from(next).length < 8) {
      setError('新密码长度至少需要 8 位')
      return
    }
    if (new TextEncoder().encode(next).length > 72) {
      setError('新密码 UTF-8 编码不能超过 72 字节')
      return
    }
    if (next === current) {
      setError('新密码不能与当前密码相同')
      return
    }

    setSubmitting(true)
    try {
      const res = await api.changePassword(current, next)
      onChanged(res.user)
    } catch (err) {
      setError(err instanceof Error ? err.message : '修改密码失败')
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <main className="change-page">
      <form className="change-card" onSubmit={handleSubmit}>
        <input type="text" name="username" autoComplete="username" value={user.username} readOnly hidden />
        <div className="change-icon">
          <KeyRound size={22} />
        </div>
        <div>
          <h1>更新访问密码</h1>
          <p>
            账号 <b>{user.username}</b> 首次登录（或密码被管理员重置）需要设置新的安全密码后方可进入控制台。
          </p>
        </div>

        <label className="change-field">
          <span>当前密码</span>
          <input
            value={current}
            onChange={(e) => setCurrent(e.target.value)}
            type={show ? 'text' : 'password'}
            autoComplete="current-password"
            placeholder="输入当前密码"
            disabled={busy}
          />
        </label>

        <label className="change-field">
          <span>
            新密码 <small>至少 8 位（不超过 72 字节）</small>
          </span>
          <input
            value={next}
            onChange={(e) => setNext(e.target.value)}
            type={show ? 'text' : 'password'}
            autoComplete="new-password"
            placeholder="输入新的安全密码"
            disabled={busy}
          />
        </label>

        <label className="change-field">
          <span>确认新密码</span>
          <input
            value={confirmValue}
            onChange={(e) => setConfirmValue(e.target.value)}
            type={show ? 'text' : 'password'}
            autoComplete="new-password"
            placeholder="再次输入新密码"
            disabled={busy}
          />
        </label>

        <label className="change-show">
          <input
            type="checkbox"
            className="liquid-switch"
            checked={show}
            onChange={(e) => setShow(e.target.checked)}
          />
          <span>显示密码</span>
        </label>

        {error && (
          <p className="auth-form-error" role="alert">
            {error}
          </p>
        )}

        <div className="change-actions">
          <button type="submit" className="btn btn-primary change-submit" disabled={busy}>
            {submitting ? '正在更新…' : '确认并进入控制台 →'}
          </button>
          <button
            type="button"
            className="btn change-logout-btn"
            disabled={busy}
            onClick={async () => {
              if (busy) return
              setLoggingOut(true)
              try {
                await onLogout()
              } finally {
                setLoggingOut(false)
              }
            }}
          >
            <LogOut size={14} /> {loggingOut ? '正在退出…' : '退出登录'}
          </button>
        </div>
      </form>
    </main>
  )
}
