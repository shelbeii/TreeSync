import React, { useEffect, useId, useRef } from 'react'
import { createPortal } from 'react-dom'
import { AlertTriangle, Check, Copy, Loader2, X } from 'lucide-react'

interface ModalProps {
  open: boolean
  onClose: () => void
  title: React.ReactNode
  subtitle?: string
  width?: number
  footer?: React.ReactNode
  children: React.ReactNode
}

export function Modal({ open, onClose, title, subtitle, width = 540, footer, children }: ModalProps) {
  const titleId = useId()
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose

  useEffect(() => {
    if (!open) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open])

  if (!open) return null
  return createPortal(
    <div className="modal-backdrop">
      <div className="modal-scrim" onMouseDown={() => onCloseRef.current()} />
      <div className="modal-dialog" style={{ maxWidth: width }} role="dialog" aria-modal="true" aria-labelledby={titleId}>
        <div className="modal-header">
          <div>
            <div className="modal-title" id={titleId}>{title}</div>
            {subtitle && <div className="modal-subtitle">{subtitle}</div>}
          </div>
          <button className="icon-btn" onClick={onClose} aria-label="关闭弹窗">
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
  title: React.ReactNode
  subtitle?: string
  width?: number
  footer?: React.ReactNode
  children: React.ReactNode
}

export function Drawer({ open, onClose, title, subtitle, width = 680, footer, children }: DrawerProps) {
  const titleId = useId()
  const onCloseRef = useRef(onClose)
  onCloseRef.current = onClose

  useEffect(() => {
    if (!open) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') onCloseRef.current()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [open])

  if (!open) return null
  return createPortal(
    <div className="modal-backdrop drawer-backdrop">
      <div className="modal-scrim" onMouseDown={() => onCloseRef.current()} />
      <div className="drawer-panel" style={{ maxWidth: width }} role="dialog" aria-modal="true" aria-labelledby={titleId}>
        <div className="modal-header">
          <div>
            <div className="modal-title" id={titleId}>{title}</div>
            {subtitle && <div className="modal-subtitle">{subtitle}</div>}
          </div>
          <button className="icon-btn" onClick={onClose} aria-label="关闭抽屉">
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
          <button className="btn" onClick={onCancel} disabled={busy}>
            {options.cancelText || '取消'}
          </button>
          <button className={btnClass} onClick={onConfirm} disabled={busy}>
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
  const pretty = React.useMemo(() => {
    try {
      return JSON.stringify(data, null, 2)
    } catch {
      return String(data)
    }
  }, [data])

  const handleCopy = async () => {
    try {
      await navigator.clipboard.writeText(pretty)
      setCopied(true)
      setTimeout(() => setCopied(false), 1800)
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
          <button className="btn" onClick={handleCopy}>
            {copied ? <Check size={14} /> : <Copy size={14} />}
            {copied ? '已复制 JSON' : '复制 JSON'}
          </button>
          <button className="btn btn-primary" onClick={onClose}>
            关闭
          </button>
        </>
      }
    >
      <pre className="json-viewer">{pretty}</pre>
    </Modal>
  )
}
