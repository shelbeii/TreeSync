import React, { useEffect, useId, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { AlertTriangle, Check, Copy, Loader2, X } from 'lucide-react'

// Shared ref-counted body scroll lock used by Modal, Drawer, GraphCanvas fullscreen, and TopologyGraph fullscreen.
// Capturing savedBodyOverflow ONLY on 0 -> 1 and restoring ONLY on 1 -> 0 prevents nested unmount scroll locks!
let bodyScrollLockCount = 0
let savedBodyOverflow: string | null = null

export function acquireBodyScrollLock(): () => void {
  if (typeof document === 'undefined') return () => {}
  if (bodyScrollLockCount === 0) {
    savedBodyOverflow = document.body.style.overflow
    document.body.style.overflow = 'hidden'
  }
  bodyScrollLockCount += 1
  let released = false
  return () => {
    if (released) return
    released = true
    bodyScrollLockCount = Math.max(0, bodyScrollLockCount - 1)
    if (bodyScrollLockCount === 0 && typeof document !== 'undefined') {
      document.body.style.overflow = savedBodyOverflow ?? ''
      savedBodyOverflow = null
    }
  }
}

// Module-level overlay stack ensures Escape ONLY closes the topmost Modal/Drawer.
const overlayStack: string[] = []

export function hasActiveModalOverlay(): boolean {
  return overlayStack.length > 0
}

const FOCUSABLE_SELECTOR = [
  'a[href]',
  'button:not([disabled])',
  'input:not([disabled]):not([type="hidden"])',
  'select:not([disabled])',
  'textarea:not([disabled])',
  '[tabindex]:not([tabindex="-1"])',
].join(', ')

function useOverlayStack(
  open: boolean,
  id: string,
  onCloseRef: React.MutableRefObject<() => void>,
  closeDisabledRef: React.MutableRefObject<boolean>,
  panelRef: React.RefObject<HTMLDivElement | null>,
): number {
  const [stackDepth, setStackDepth] = useState(0)

  useEffect(() => {
    if (!open) return
    const prevActive = typeof document !== 'undefined' ? (document.activeElement as HTMLElement | null) : null
    const releaseScroll = acquireBodyScrollLock()
    overlayStack.push(id)
    setStackDepth(Math.max(0, overlayStack.length - 1))
    // Move keyboard focus into the dialog so Enter/Space cannot accidentally trigger background buttons.
    const raf = window.requestAnimationFrame(() => {
      if (panelRef.current && !panelRef.current.contains(document.activeElement)) {
        panelRef.current.focus({ preventScroll: true })
      }
    })
    const onKey = (e: KeyboardEvent) => {
      if (overlayStack[overlayStack.length - 1] !== id) return
      if (e.key === 'Escape') {
        e.stopPropagation()
        if (!closeDisabledRef.current) {
          onCloseRef.current()
        }
        return
      }
      if (e.key === 'Tab' && panelRef.current) {
        const nodes = Array.from(panelRef.current.querySelectorAll<HTMLElement>(FOCUSABLE_SELECTOR)).filter(
          (el) => el.offsetParent !== null || el === document.activeElement,
        )
        if (nodes.length === 0) {
          e.preventDefault()
          panelRef.current.focus({ preventScroll: true })
          return
        }
        const first = nodes[0]
        const last = nodes[nodes.length - 1]
        const active = document.activeElement as HTMLElement | null
        if (e.shiftKey) {
          if (!active || active === first || !panelRef.current.contains(active)) {
            e.preventDefault()
            last.focus({ preventScroll: true })
          }
        } else if (!active || active === last || !panelRef.current.contains(active)) {
          e.preventDefault()
          first.focus({ preventScroll: true })
        }
      }
    }
    window.addEventListener('keydown', onKey)
    return () => {
      window.cancelAnimationFrame(raf)
      window.removeEventListener('keydown', onKey)
      const idx = overlayStack.lastIndexOf(id)
      if (idx >= 0) overlayStack.splice(idx, 1)
      releaseScroll()
      if (prevActive && typeof prevActive.focus === 'function' && document.contains(prevActive)) {
        prevActive.focus({ preventScroll: true })
      }
    }
  }, [open, id, onCloseRef, closeDisabledRef, panelRef])

  return stackDepth
}

interface ModalProps {
  open: boolean
  onClose: () => void
  closeDisabled?: boolean
  title: React.ReactNode
  subtitle?: string
  width?: number
  footer?: React.ReactNode
  children: React.ReactNode
}

export function Modal({ open, onClose, closeDisabled = false, title, subtitle, width = 540, footer, children }: ModalProps) {
  const titleId = useId()
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose
  const closeDisabledRef = useRef(closeDisabled)
  closeDisabledRef.current = closeDisabled
  const panelRef = useRef<HTMLDivElement>(null)

  const stackDepth = useOverlayStack(open, titleId, onCloseRef, closeDisabledRef, panelRef)

  if (!open) return null
  return createPortal(
    <div className="modal-backdrop" style={{ zIndex: 1000 + Math.min(stackDepth, 15) * 10 }}>
      <div
        className="modal-scrim"
        onMouseDown={(e) => {
          if (e.button === 0 && !closeDisabledRef.current) onCloseRef.current()
        }}
      />
      <div
        ref={panelRef}
        tabIndex={-1}
        className="modal-dialog"
        style={{ maxWidth: width, outline: 'none' }}
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
      >
        <div className="modal-header">
          <div>
            <div className="modal-title" id={titleId}>{title}</div>
            {subtitle && <div className="modal-subtitle">{subtitle}</div>}
          </div>
          <button type="button" className="icon-btn" disabled={closeDisabled} onClick={onClose} aria-label="关闭弹窗">
            <X size={16} />
          </button>
        </div>
        <div className="modal-body">{children}</div>
        {footer && <div className="modal-footer">{footer}</div>}
      </div>
    </div>,
    document.body,
  )
}

interface DrawerProps {
  open: boolean
  onClose: () => void
  closeDisabled?: boolean
  title: React.ReactNode
  subtitle?: string
  width?: number
  footer?: React.ReactNode
  children: React.ReactNode
}

export function Drawer({ open, onClose, closeDisabled = false, title, subtitle, width = 680, footer, children }: DrawerProps) {
  const titleId = useId()
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose
  const closeDisabledRef = useRef(closeDisabled)
  closeDisabledRef.current = closeDisabled
  const panelRef = useRef<HTMLDivElement>(null)

  const stackDepth = useOverlayStack(open, titleId, onCloseRef, closeDisabledRef, panelRef)

  if (!open) return null
  return createPortal(
    <div className="modal-backdrop drawer-backdrop" style={{ zIndex: 1000 + Math.min(stackDepth, 15) * 10 }}>
      <div
        className="modal-scrim"
        onMouseDown={(e) => {
          if (e.button === 0 && !closeDisabledRef.current) onCloseRef.current()
        }}
      />
      <div
        ref={panelRef}
        tabIndex={-1}
        className="drawer-panel"
        style={{ maxWidth: width, outline: 'none' }}
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
      >
        <div className="modal-header">
          <div>
            <div className="modal-title" id={titleId}>{title}</div>
            {subtitle && <div className="modal-subtitle">{subtitle}</div>}
          </div>
          <button type="button" className="icon-btn" disabled={closeDisabled} onClick={onClose} aria-label="关闭抽屉">
            <X size={16} />
          </button>
        </div>
        <div className="drawer-body">{children}</div>
        {footer && <div className="modal-footer">{footer}</div>}
      </div>
    </div>,
    document.body,
  )
}

export interface ConfirmOptions {
  title: string
  message: React.ReactNode
  confirmText?: string
  cancelText?: string
  tone?: 'danger' | 'warning' | 'primary'
}

interface ConfirmDialogProps {
  open: boolean
  options: ConfirmOptions | null
  busy?: boolean
  onCancel: () => void
  onConfirm: () => void
}

export function ConfirmDialog({ open, options, busy, onCancel, onConfirm }: ConfirmDialogProps) {
  if (!open || !options) return null
  const tone = options.tone || 'primary'
  const btnClass =
    tone === 'danger' ? 'btn btn-danger' : tone === 'warning' ? 'btn btn-warning' : 'btn btn-primary'
  return (
    <Modal
      open={open}
      onClose={busy ? () => {} : onCancel}
      closeDisabled={Boolean(busy)}
      width={460}
      title={
        <span style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
          <AlertTriangle
            size={18}
            color={tone === 'danger' ? 'var(--danger)' : tone === 'warning' ? 'var(--warning)' : 'var(--cyan)'}
          />
          {options.title}
        </span>
      }
      footer={
        <>
          <button type="button" className="btn" onClick={onCancel} disabled={busy}>
            {options.cancelText || '取消'}
          </button>
          <button type="button" className={btnClass} onClick={onConfirm} disabled={busy}>
            {busy && <Loader2 size={14} className="spin" />}
            {busy ? '执行中...' : options.confirmText || '确认执行'}
          </button>
        </>
      }
    >
      <div style={{ fontSize: 13.5, lineHeight: 1.7, color: 'var(--text-secondary)' }}>{options.message}</div>
    </Modal>
  )
}

interface JsonViewerModalProps {
  open: boolean
  onClose: () => void
  title: string
  subtitle?: string
  data: unknown
}

export function JsonViewerModal({ open, onClose, title, subtitle, data }: JsonViewerModalProps) {
  const [copied, setCopied] = React.useState(false)
  const copyTimerRef = useRef<number | null>(null)

  useEffect(() => {
    if (!open) {
      setCopied(false)
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current)
        copyTimerRef.current = null
      }
    }
    return () => {
      if (copyTimerRef.current !== null) {
        window.clearTimeout(copyTimerRef.current)
        copyTimerRef.current = null
      }
    }
  }, [open])

  const pretty = React.useMemo(() => {
    if (!open) return ''
    try {
      return JSON.stringify(data, null, 2)
    } catch {
      return String(data)
    }
  }, [open, data])

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(pretty)
      setCopied(true)
      if (copyTimerRef.current !== null) window.clearTimeout(copyTimerRef.current)
      copyTimerRef.current = window.setTimeout(() => {
        setCopied(false)
        copyTimerRef.current = null
      }, 1800)
    } catch {
      // ignore clipboard restrictions
    }
  }

  return (
    <Modal
      open={open}
      onClose={onClose}
      title={title}
      subtitle={subtitle}
      width={700}
      footer={
        <>
          <button type="button" className="btn" onClick={handleCopy}>
            {copied ? <Check size={14} /> : <Copy size={14} />}
            {copied ? '已复制 JSON' : '复制 JSON'}
          </button>
          <button type="button" className="btn btn-primary" onClick={onClose}>
            关闭
          </button>
        </>
      }
    >
      <pre className="json-viewer">{pretty}</pre>
    </Modal>
  )
}
