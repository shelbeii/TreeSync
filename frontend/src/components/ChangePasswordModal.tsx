import React, { useEffect, useState } from 'react'
import { KeyRound } from 'lucide-react'
import { api, ConsoleUser } from '../api/client'
import { Modal } from './Modal'

interface ChangePasswordModalProps {
  open: boolean
  username: string
  onClose: () => void
  onChanged: (user: ConsoleUser) => void
}

export const ChangePasswordModal: React.FC<ChangePasswordModalProps> = ({
  open,
  username,
  onClose,
  onChanged,
}) => {
  const [current, setCurrent] = useState('')
  const [next, setNext] = useState('')
  const [confirmValue, setConfirmValue] = useState('')
  const [show, setShow] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')

  useEffect(() => {
    if (open) {
      setCurrent('')
      setNext('')
      setConfirmValue('')
      setShow(false)
      setError('')
      setBusy(false)
    }
  }, [open])

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (busy) return
    setError('')
    if (!current || !next || !confirmValue) {
      setError('请完整填写所有密码项')
      return
    }
    if (next.length < 8) {
      setError('新密码长度至少为 8 位')
      return
    }
    if (next !== confirmValue) {
      setError('两次输入的新密码不一致')
      return
    }
    if (next === current) {
      setError('新密码不能与当前密码相同')
      return
    }

    setBusy(true)
    try {
      const res = await api.changePassword(current, next)
      onChanged(res.user)
      onClose()
    } catch (err) {
      setError(err instanceof Error ? err.message : '修改密码失败')
    } finally {
      setBusy(false)
    }
  }

  return (
    <Modal
      open={open}
      onClose={busy ? () => {} : onClose}
      width={460}
      title={
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <KeyRound size={17} color="var(--cyan)" />
          修改个人密码
        </span>
      }
      subtitle={`账号 ${username} · 修改后将自动轮换当前会话并下线其他设备`}
      footer={
        <>
          <button type="button" className="btn" onClick={onClose} disabled={busy}>
            取消
          </button>
          <button type="submit" form="self-change-password-form" className="btn btn-primary" disabled={busy}>
            {busy ? '更新中…' : '确认修改'}
          </button>
        </>
      }
    >
      <form id="self-change-password-form" onSubmit={handleSubmit} style={{ display: 'grid', gap: 13 }}>
        <div className="field">
          <label>当前密码</label>
          <input
            className="input"
            type={show ? 'text' : 'password'}
            autoComplete="current-password"
            value={current}
            onChange={(e) => setCurrent(e.target.value)}
            placeholder="请输入当前密码"
            disabled={busy}
          />
        </div>
        <div className="field">
          <label>新密码（至少 8 位）</label>
          <input
            className="input"
            type={show ? 'text' : 'password'}
            autoComplete="new-password"
            value={next}
            onChange={(e) => setNext(e.target.value)}
            placeholder="请输入新密码"
            disabled={busy}
          />
        </div>
        <div className="field">
          <label>确认新密码</label>
          <input
            className="input"
            type={show ? 'text' : 'password'}
            autoComplete="new-password"
            value={confirmValue}
            onChange={(e) => setConfirmValue(e.target.value)}
            placeholder="请再次输入新密码"
            disabled={busy}
          />
        </div>
        <label style={{ display: 'inline-flex', alignItems: 'center', gap: 8, fontSize: 12.5, color: 'var(--text-secondary)', cursor: 'pointer' }}>
          <input
            type="checkbox"
            className="liquid-switch"
            checked={show}
            onChange={(e) => setShow(e.target.checked)}
          />
          显示密码
        </label>
        {error && <div className="banner banner-danger" style={{ marginBottom: 0 }}>{error}</div>}
      </form>
    </Modal>
  )
}
