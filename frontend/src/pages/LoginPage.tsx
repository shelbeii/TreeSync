import React, { useEffect, useRef, useState } from 'react'
import { BookOpen, GitBranch, Lock, User } from 'lucide-react'
import { api, ConsoleUser, getDocsUrl } from '../api/client'
import loginBgUrl from '../assets/login-bg.webp'

interface LoginPageProps {
  onSuccess: (user: ConsoleUser) => void
  exiting?: boolean
  bootError?: string | null
}

const LOGIN_TRANSITION_MS = 700
const PARTICLES = Array.from({ length: 12 }, (_, i) => i + 1)

export const LoginPage: React.FC<LoginPageProps> = ({ onSuccess, exiting = false, bootError = null }) => {
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [showPassword, setShowPassword] = useState(false)
  const [capsLock, setCapsLock] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState('')
  const [bgLoaded, setBgLoaded] = useState(false)
  const [entering, setEntering] = useState(() => {
    if (typeof window === 'undefined') return false
    return !window.matchMedia('(prefers-reduced-motion: reduce)').matches
  })

  const pageRef = useRef<HTMLElement | null>(null)
  const bgImgRef = useRef<HTMLImageElement | null>(null)
  const targetRef = useRef({ x: 0.5, y: 0.44 })
  const currentRef = useRef({ x: 0.5, y: 0.44 })
  const reduceMotionRef = useRef(false)

  useEffect(() => {
    if (!entering) return
    const timer = window.setTimeout(() => setEntering(false), 700)
    return () => window.clearTimeout(timer)
  }, [entering])

  useEffect(() => {
    const img = bgImgRef.current
    if (img?.complete && img.naturalWidth > 0) {
      setBgLoaded(true)
    }
  }, [])

  const rafIdRef = useRef(0)
  const mountedRef = useRef(true)
  const loginDelayTimerRef = useRef(0)
  const focusRafRef = useRef(0)

  const kickParallaxLoop = () => {
    if (rafIdRef.current || reduceMotionRef.current) return
    const tick = () => {
      const cur = currentRef.current
      const tgt = targetRef.current
      const dx = tgt.x - cur.x
      const dy = tgt.y - cur.y
      cur.x += dx * 0.07
      cur.y += dy * 0.07
      const el = pageRef.current
      if (el) {
        el.style.setProperty('--mx', cur.x.toFixed(4))
        el.style.setProperty('--my', cur.y.toFixed(4))
        el.style.setProperty('--px', `${((cur.x - 0.5) * 24).toFixed(2)}px`)
        el.style.setProperty('--py', `${((cur.y - 0.5) * 16).toFixed(2)}px`)
      }
      if (Math.abs(dx) < 0.0005 && Math.abs(dy) < 0.0005) {
        rafIdRef.current = 0
        return
      }
      rafIdRef.current = window.requestAnimationFrame(tick)
    }
    rafIdRef.current = window.requestAnimationFrame(tick)
  }

  useEffect(() => {
    mountedRef.current = true
    reduceMotionRef.current = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    return () => {
      mountedRef.current = false
      if (rafIdRef.current) {
        window.cancelAnimationFrame(rafIdRef.current)
        rafIdRef.current = 0
      }
      if (loginDelayTimerRef.current) {
        window.clearTimeout(loginDelayTimerRef.current)
        loginDelayTimerRef.current = 0
      }
      if (focusRafRef.current) {
        window.cancelAnimationFrame(focusRafRef.current)
        focusRafRef.current = 0
      }
    }
  }, [])

  const handlePointerMove = (e: React.PointerEvent<HTMLElement>) => {
    if (exiting || reduceMotionRef.current || !pageRef.current) return
    const rect = pageRef.current.getBoundingClientRect()
    targetRef.current = {
      x: Math.min(1, Math.max(0, (e.clientX - rect.left) / Math.max(rect.width, 1))),
      y: Math.min(1, Math.max(0, (e.clientY - rect.top) / Math.max(rect.height, 1))),
    }
    kickParallaxLoop()
  }

  const handlePointerLeave = () => {
    if (exiting) return
    targetRef.current = { x: 0.5, y: 0.44 }
    kickParallaxLoop()
  }

  const usernameRef = useRef<HTMLInputElement | null>(null)
  const passwordRef = useRef<HTMLInputElement | null>(null)

  const checkCaps = (e: React.KeyboardEvent<HTMLInputElement>) => {
    setCapsLock(Boolean(e.getModifierState?.('CapsLock')))
  }

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (submitting) return
    setError('')
    // Fall back to DOM input values so browser/extension password autofill works even when React onChange lags.
    const rawUser = usernameRef.current?.value ?? username
    const rawPass = passwordRef.current?.value ?? password
    if (rawUser !== username) setUsername(rawUser)
    if (rawPass !== password) setPassword(rawPass)
    const trimmedUser = rawUser.trim()
    if (!trimmedUser || !rawPass) {
      setError('请输入账号和密码')
      if (!trimmedUser) usernameRef.current?.focus()
      else passwordRef.current?.focus()
      return
    }

    setSubmitting(true)
    const startedAt = Date.now()
    let loggedUser: ConsoleUser | null = null
    let failure: unknown = null

    try {
      const res = await api.login(trimmedUser, rawPass)
      loggedUser = res.user
    } catch (err) {
      failure = err
    }

    const reducedMotion =
      typeof window !== 'undefined' && window.matchMedia('(prefers-reduced-motion: reduce)').matches
    const remaining = reducedMotion ? 0 : LOGIN_TRANSITION_MS - (Date.now() - startedAt)
    if (remaining > 0) {
      await new Promise<void>((resolve) => {
        loginDelayTimerRef.current = window.setTimeout(() => {
          loginDelayTimerRef.current = 0
          resolve()
        }, remaining)
      })
    }
    if (!mountedRef.current) return

    if (failure || !loggedUser) {
      const rawMsg = failure instanceof Error ? failure.message : ''
      const friendlyMsg =
        !rawMsg || /failed to fetch|networkerror|load failed/i.test(rawMsg)
          ? '无法连接到控制面服务，请确认后端已启动'
          : rawMsg
      setError(friendlyMsg)
      setSubmitting(false)
      focusRafRef.current = window.requestAnimationFrame(() => {
        focusRafRef.current = 0
        if (mountedRef.current) passwordRef.current?.focus()
      })
      return
    }

    onSuccess(loggedUser)
  }

  return (
    <main
      ref={pageRef}
      className={`auth-page ${exiting ? 'exiting' : ''}`.trim()}
      aria-hidden={exiting || undefined}
      onPointerMove={handlePointerMove}
      onPointerLeave={handlePointerLeave}
    >
      <div className="auth-backdrop" aria-hidden="true">
        <img
          ref={bgImgRef}
          className={`auth-bg-image ${bgLoaded ? 'ready' : ''}`.trim()}
          src={loginBgUrl}
          alt=""
          decoding="async"
          fetchPriority="high"
          onLoad={() => setBgLoaded(true)}
          onError={() => setBgLoaded(true)}
        />
        <div className="auth-bg-scrim" />
        <div className="auth-spotlight" />
        <div className="auth-particles">
          {PARTICLES.map((n) => (
            <i key={n} style={{ '--i': n } as React.CSSProperties} />
          ))}
        </div>
      </div>

      <section className="auth-stage" aria-label="控制台登录">
        <form
          name="login"
          method="post"
          action="/api/v1/auth/login"
          autoComplete="on"
          noValidate
          className={`auth-card ${submitting ? 'submitting' : ''}`}
          aria-busy={submitting}
          onSubmit={handleSubmit}
        >
          <span className="auth-card-topline" aria-hidden="true" />
          <div className="auth-card-content" aria-hidden={submitting || undefined}>
            <header className="auth-heading">
              <div className="auth-symbol" aria-hidden="true">
                <i />
                <GitBranch size={24} strokeWidth={2.4} />
              </div>
              <div className="auth-brand-kicker">
                Tree<span>Sync</span>
              </div>
              <h1>登录控制台</h1>
              <p className="auth-subtitle">多级树形数据 · 双向实时同步引擎</p>
            </header>

            <div className="auth-fields">
              <div className="auth-field">
                <label htmlFor="login-username" className="auth-field-caption">
                  <b>账号</b>
                </label>
                <span className="auth-input-field has-icon">
                  <User size={16} className="auth-input-icon" aria-hidden="true" />
                  <input
                    ref={usernameRef}
                    id="login-username"
                    name="username"
                    type="text"
                    value={username}
                    onChange={(e) => setUsername(e.target.value)}
                    autoComplete="username"
                    autoCapitalize="none"
                    autoCorrect="off"
                    spellCheck={false}
                    placeholder="输入账号"
                    disabled={submitting}
                  />
                </span>
              </div>

              <div className="auth-field">
                <label htmlFor="login-password" className="auth-field-caption">
                  <b>密码</b>
                </label>
                <span className="auth-input-field has-icon auth-password-field">
                  <Lock size={16} className="auth-input-icon" aria-hidden="true" />
                  <input
                    ref={passwordRef}
                    id="login-password"
                    name="password"
                    type={showPassword ? 'text' : 'password'}
                    value={password}
                    onChange={(e) => setPassword(e.target.value)}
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
              </div>
            </div>

            {capsLock && <p className="auth-caps">Caps Lock 大写锁定已开启</p>}
            {(error || bootError) && (
              <p className="auth-form-error" role="alert">
                {error || bootError}
              </p>
            )}

            <button type="submit" className="btn btn-primary auth-submit" disabled={submitting}>
              <span>{submitting ? '登录中…' : '登录控制台'}</span>
            </button>

            <footer className="auth-card-footer">
              <a
                className="auth-back"
                href={getDocsUrl()}
                target="_blank"
                rel="noreferrer"
                tabIndex={submitting ? -1 : undefined}
              >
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

        <div className={`auth-feature-bar ${submitting ? 'dimmed' : ''}`} aria-hidden={submitting}>
          <span>零外部中间件</span>
          <i aria-hidden="true" />
          <span>边车隔离存储</span>
          <i aria-hidden="true" />
          <span>Merkle 一致性巡检自愈</span>
        </div>
      </section>
      {entering && !exiting && <div className="auth-enter-veil" aria-hidden="true" />}
    </main>
  )
}
