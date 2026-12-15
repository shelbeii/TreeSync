import React, { useEffect, useRef, useState } from 'react'
import { BookOpen, GitBranch } from 'lucide-react'
import { api, ConsoleUser, getDocsUrl } from '../api/client'

interface LoginPageProps {
  onSuccess: (user: ConsoleUser) => void
}

const LOGIN_TRANSITION_MS = 700
const PARTICLES = Array.from({ length: 18 }, (_, i) => i + 1)

export const LoginPage: React.FC<LoginPageProps> = ({ onSuccess }) => {
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [showPassword, setShowPassword] = useState(false)
  const [capsLock, setCapsLock] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState('')

  const visualRef = useRef<HTMLElement | null>(null)
  const targetRef = useRef({ x: 0.42, y: 0.38 })
  const currentRef = useRef({ x: 0.42, y: 0.38 })
  const reduceMotionRef = useRef(false)

  useEffect(() => {
    reduceMotionRef.current = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    if (reduceMotionRef.current) return

    let rafId = 0
    const tick = () => {
      const cur = currentRef.current
      const tgt = targetRef.current
      cur.x += (tgt.x - cur.x) * 0.08
      cur.y += (tgt.y - cur.y) * 0.08
      const el = visualRef.current
      if (el) {
        el.style.setProperty('--mx', cur.x.toFixed(4))
        el.style.setProperty('--my', cur.y.toFixed(4))
        el.style.setProperty('--px', `${((cur.x - 0.5) * 28).toFixed(2)}px`)
        el.style.setProperty('--py', `${((cur.y - 0.5) * 20).toFixed(2)}px`)
      }
      rafId = window.requestAnimationFrame(tick)
    }
    rafId = window.requestAnimationFrame(tick)
    return () => {
      if (rafId) window.cancelAnimationFrame(rafId)
    }
  }, [])

  const handlePointerMove = (e: React.PointerEvent<HTMLElement>) => {
    if (reduceMotionRef.current || !visualRef.current) return
    const rect = visualRef.current.getBoundingClientRect()
    targetRef.current = {
      x: Math.min(1.15, Math.max(-0.05, (e.clientX - rect.left) / Math.max(rect.width, 1))),
      y: Math.min(1, Math.max(0, (e.clientY - rect.top) / Math.max(rect.height, 1))),
    }
  }

  const handlePointerLeave = () => {
    targetRef.current = { x: 0.42, y: 0.38 }
  }

  const checkCaps = (e: React.KeyboardEvent<HTMLInputElement>) => {
    setCapsLock(Boolean(e.getModifierState?.('CapsLock')))
  }

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (submitting) return
    setError('')
    const trimmedUser = username.trim()
    if (!trimmedUser || !password) {
      setError('请输入账号和密码')
      return
    }

    setSubmitting(true)
    const startedAt = Date.now()
    let loggedUser: ConsoleUser | null = null
    let failure: unknown = null

    try {
      const res = await api.login(trimmedUser, password)
      loggedUser = res.user
    } catch (err) {
      failure = err
    }

    const remaining = LOGIN_TRANSITION_MS - (Date.now() - startedAt)
    if (remaining > 0) {
      await new Promise((resolve) => window.setTimeout(resolve, remaining))
    }

    if (failure || !loggedUser) {
      const rawMsg = failure instanceof Error ? failure.message : ''
      const friendlyMsg =
        !rawMsg || /failed to fetch|networkerror|load failed/i.test(rawMsg)
          ? '无法连接到控制面服务，请确认后端已启动'
          : rawMsg
      setError(friendlyMsg)
      setSubmitting(false)
      return
    }

    onSuccess(loggedUser)
  }

  return (
    <main className="auth-page" onPointerMove={handlePointerMove} onPointerLeave={handlePointerLeave}>
      <section ref={visualRef} className="auth-visual">
        <div className="auth-mesh" aria-hidden="true" />
        <div className="auth-grid" aria-hidden="true" />
        <div className="auth-spotlight" aria-hidden="true" />
        <div className="auth-parallax" aria-hidden="true">
          <div className="auth-orb orb-a" />
          <div className="auth-orb orb-b" />
          <div className="auth-orb orb-c" />
          <div className="auth-orbit orbit-a">
            <span />
            <span />
          </div>
          <div className="auth-orbit orbit-b">
            <span />
          </div>
        </div>
        <div className="auth-particles" aria-hidden="true">
          {PARTICLES.map((n) => (
            <i key={n} style={{ '--i': n } as React.CSSProperties} />
          ))}
        </div>

        <div className="auth-visual-content">
          <div className="auth-brand-mark">
            <GitBranch size={24} strokeWidth={2.3} />
          </div>
          <h1>
            多级树形数据
            <br />
            <em>双向实时同步。</em>
          </h1>
          <p>
            面向任意多级树形拓扑的轻量级分布式数据库双向同步引擎，提供反向隧道穿透、字段级无损合并与 Merkle 一致性巡检自愈。
          </p>
          <div className="auth-feature">
            零外部中间件 · 边车隔离存储 · 全链路审计治理
          </div>
        </div>
      </section>

      <section className="auth-form-zone">
        <form
          className={`auth-card ${submitting ? 'submitting' : ''}`}
          aria-busy={submitting}
          onSubmit={handleSubmit}
        >
          <span className="auth-card-topline" aria-hidden="true" />
          <div className="auth-card-content" aria-hidden={submitting}>
            <div className="auth-mobile-brand">
              <b>
                Tree<span>Sync</span>
              </b>
            </div>

            <header className="auth-heading">
              <div className="auth-symbol" aria-hidden="true">
                <i />
                <GitBranch size={22} strokeWidth={2.4} />
              </div>
              <div>
                <h2>登录控制台</h2>
              </div>
            </header>

            <label className="auth-field">
              <span className="auth-field-caption">
                <b>账号</b>
              </span>
              <span className="auth-input-field">
                <input
                  value={username}
                  onChange={(e) => setUsername(e.target.value)}
                  autoComplete="username"
                  placeholder="输入账号（默认 admin）"
                  disabled={submitting}
                />
              </span>
            </label>

            <label className="auth-field">
              <span className="auth-field-caption">
                <b>密码</b>
              </span>
              <span className="auth-input-field auth-password-field">
                <input
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  type={showPassword ? 'text' : 'password'}
                  autoComplete="current-password"
                  placeholder="输入登录密码"
                  disabled={submitting}
                  onKeyUp={checkCaps}
                  onKeyDown={checkCaps}
                />
                <button
                  type="button"
                  aria-label={showPassword ? '隐藏密码' : '显示密码'}
                  onClick={() => setShowPassword((v) => !v)}
                  disabled={submitting}
                >
                  {showPassword ? '隐藏' : '显示'}
                </button>
              </span>
            </label>

            {capsLock && <p className="auth-caps">Caps Lock 大写锁定已开启</p>}
            {error && (
              <p className="auth-form-error" role="alert">
                {error}
              </p>
            )}

            <button type="submit" className="btn btn-primary auth-submit" disabled={submitting}>
              <span>{submitting ? '登录中…' : '登录控制台'}</span>
            </button>

            <footer className="auth-card-footer">
              <a className="auth-back" href={getDocsUrl()} target="_blank" rel="noreferrer">
                <BookOpen size={13} /> 使用文档 →
              </a>
            </footer>
          </div>

          <div className="auth-loader" aria-hidden={!submitting} role="status" aria-live="polite">
            <div className="auth-loader-visual" aria-hidden="true">
              <span className="auth-loader-ring ring-a" />
              <span className="auth-loader-ring ring-b" />
              <span className="auth-loader-core">
                <GitBranch size={22} strokeWidth={2.4} />
              </span>
              <i />
              <i />
              <i />
            </div>
            <span className="auth-loader-label">正在验证</span>
          </div>
        </form>
      </section>
    </main>
  )
}
