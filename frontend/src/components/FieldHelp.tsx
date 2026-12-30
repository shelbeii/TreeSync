import React, { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { HelpCircle, Lightbulb, Sparkles, X } from 'lucide-react'

export interface FieldHelpDoc {
  title: string
  summary: string
  options?: { label: string; desc: string }[]
  examples: string[]
  tip?: string
}

interface FieldHelpProps {
  doc: FieldHelpDoc
  buttonLabel?: string
}

export const FieldHelp: React.FC<FieldHelpProps> = React.memo(({ doc, buttonLabel }) => {
  const [open, setOpen] = useState(false)
  const [pos, setPos] = useState<{
    top?: number
    bottom?: number
    left: number
    width: number
    maxBodyHeight: number
  }>({
    top: 80,
    left: 16,
    width: 400,
    maxBodyHeight: 360,
  })
  const btnRef = useRef<HTMLButtonElement>(null)
  const popRef = useRef<HTMLDivElement>(null)

  const updatePosition = () => {
    const btn = btnRef.current
    if (!btn) return
    const rect = btn.getBoundingClientRect()
    if (rect.bottom < 0 || rect.top > window.innerHeight) {
      setOpen(false)
      return
    }
    const width = Math.min(430, window.innerWidth - 28)
    let left = Math.round(rect.left - 16)
    if (left + width > window.innerWidth - 14) {
      left = Math.round(window.innerWidth - width - 14)
    }
    if (left < 14) left = 14

    const headerReserve = 50
    const edgePadding = 16
    const spaceBelow = window.innerHeight - rect.bottom - 8 - edgePadding
    const spaceAbove = rect.top - 8 - edgePadding

    const next =
      spaceBelow >= spaceAbove
        ? {
            top: Math.round(rect.bottom + 8),
            bottom: undefined,
            left,
            width,
            maxBodyHeight: Math.round(Math.max(160, Math.min(500, spaceBelow - headerReserve))),
          }
        : {
            top: undefined,
            bottom: Math.round(window.innerHeight - rect.top + 8),
            left,
            width,
            maxBodyHeight: Math.round(Math.max(160, Math.min(500, spaceAbove - headerReserve))),
          }

    setPos((prev) =>
      prev.top === next.top &&
      prev.bottom === next.bottom &&
      prev.left === next.left &&
      prev.width === next.width &&
      prev.maxBodyHeight === next.maxBodyHeight
        ? prev
        : next,
    )
  }

  useLayoutEffect(() => {
    if (open) updatePosition()
  }, [open])

  useEffect(() => {
    if (!open) return
    let rafId = 0
    const onDocDown = (e: MouseEvent) => {
      const target = e.target as Node
      if (btnRef.current?.contains(target) || popRef.current?.contains(target)) return
      setOpen(false)
    }
    const onKey = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopImmediatePropagation()
        setOpen(false)
        btnRef.current?.focus({ preventScroll: true })
      }
    }
    const onScrollOrResize = () => {
      if (rafId) return
      rafId = window.requestAnimationFrame(() => {
        rafId = 0
        updatePosition()
      })
    }

    document.addEventListener('mousedown', onDocDown)
    window.addEventListener('keydown', onKey, true)
    window.addEventListener('resize', onScrollOrResize, { passive: true })
    window.addEventListener('scroll', onScrollOrResize, { passive: true, capture: true })
    return () => {
      if (rafId) window.cancelAnimationFrame(rafId)
      document.removeEventListener('mousedown', onDocDown)
      window.removeEventListener('keydown', onKey, true)
      window.removeEventListener('resize', onScrollOrResize)
      window.removeEventListener('scroll', onScrollOrResize, true)
    }
  }, [open])

  return (
    <>
      <button
        ref={btnRef}
        type="button"
        className={`help-trigger-btn ${open ? 'active' : ''}`}
        title={`点击查看「${doc.title}」详细说明与举例`}
        aria-label={`查看${doc.title}说明`}
        aria-expanded={open}
        onClick={(e) => {
          e.preventDefault()
          e.stopPropagation()
          setOpen((v) => !v)
        }}
      >
        <HelpCircle size={13} />
        {buttonLabel && <span>{buttonLabel}</span>}
      </button>

      {open &&
        createPortal(
          <div
            ref={popRef}
            className="help-popover"
            role="dialog"
            aria-label={`${doc.title}说明`}
            style={{
              width: pos.width,
              left: pos.left,
              top: pos.top,
              bottom: pos.bottom,
            }}
          >
            <div className="help-popover-header">
              <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
                <HelpCircle size={15} color="var(--cyan)" />
                <strong>{doc.title}</strong>
              </div>
              <button
                type="button"
                className="icon-btn"
                style={{ width: 24, height: 24 }}
                onClick={() => setOpen(false)}
                aria-label="关闭说明"
              >
                <X size={14} />
              </button>
            </div>

            <div className="help-popover-body" style={{ maxHeight: pos.maxBodyHeight }}>
              <p className="help-summary">{doc.summary}</p>

              {doc.options && doc.options.length > 0 && (
                <div className="help-options">
                  {doc.options.map((opt) => (
                    <div key={opt.label} className="help-option-item">
                      <span className="help-option-label">{opt.label}</span>
                      <span className="help-option-desc">{opt.desc}</span>
                    </div>
                  ))}
                </div>
              )}

              {doc.examples.length > 0 && (
                <div className="help-example-box">
                  <div className="help-box-title">
                    <Sparkles size={13} color="var(--success)" />
                    <span>举例说明</span>
                  </div>
                  <ul>
                    {doc.examples.map((ex, i) => (
                      <li key={i}>{ex}</li>
                    ))}
                  </ul>
                </div>
              )}

              {doc.tip && (
                <div className="help-tip-box">
                  <Lightbulb size={13} color="var(--warning)" style={{ flexShrink: 0, marginTop: 2 }} />
                  <span>{doc.tip}</span>
                </div>
              )}
            </div>
          </div>,
          document.body,
        )}
    </>
  )
})
