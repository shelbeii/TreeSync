import React, { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'

export interface HoverTipProps {
  content: React.ReactNode
  delay?: number
  maxWidth?: number
  preferPlacement?: 'top' | 'bottom'
  children: React.ReactNode
}

export const HoverTip: React.FC<HoverTipProps> = ({
  content,
  delay = 140,
  maxWidth = 360,
  preferPlacement = 'bottom',
  children,
}) => {
  const hostRef = useRef<HTMLSpanElement | null>(null)
  const tipRef = useRef<HTMLDivElement | null>(null)
  const timerRef = useRef<number>(0)
  const [open, setOpen] = useState(false)
  const [placement, setPlacement] = useState<'top' | 'bottom'>(preferPlacement)
  const maxWidthCss = `min(${maxWidth}px, calc(100vw - 24px))`
  const [style, setStyle] = useState<React.CSSProperties>({
    opacity: 0,
    left: '-9999px',
    top: '-9999px',
    maxWidth: maxWidthCss,
  })

  const clearTimer = useCallback(() => {
    if (timerRef.current) {
      window.clearTimeout(timerRef.current)
      timerRef.current = 0
    }
  }, [])

  const place = useCallback(() => {
    const host = hostRef.current
    const tip = tipRef.current
    if (!host || !tip) return
    // Ensure final maxWidth is applied before measuring dimensions on first mount.
    tip.style.maxWidth = maxWidthCss
    const rect = host.getBoundingClientRect()
    const viewportW = document.documentElement.clientWidth || window.innerWidth
    const viewportH = document.documentElement.clientHeight || window.innerHeight
    const gap = 10
    const pad = 12
    const tipW = tip.offsetWidth
    const tipH = tip.offsetHeight

    let nextPlacement: 'top' | 'bottom' = preferPlacement
    const spaceBelow = viewportH - rect.bottom - pad
    const spaceAbove = rect.top - pad
    if (preferPlacement === 'bottom' && spaceBelow < tipH + gap && spaceAbove > spaceBelow) {
      nextPlacement = 'top'
    } else if (preferPlacement === 'top' && spaceAbove < tipH + gap && spaceBelow > spaceAbove) {
      nextPlacement = 'bottom'
    }

    let left = rect.left + rect.width / 2 - tipW / 2
    left = Math.min(viewportW - tipW - pad, Math.max(pad, left))
    const top =
      nextPlacement === 'bottom'
        ? Math.min(viewportH - tipH - pad, rect.bottom + gap)
        : Math.max(pad, rect.top - gap - tipH)
    const arrowLeft = Math.min(tipW - 18, Math.max(18, rect.left + rect.width / 2 - left))

    setPlacement(nextPlacement)
    setStyle({
      left: `${Math.round(left)}px`,
      top: `${Math.round(top)}px`,
      maxWidth: maxWidthCss,
      opacity: 1,
      '--tip-arrow-left': `${Math.round(arrowLeft)}px`,
    } as React.CSSProperties)
  }, [preferPlacement, maxWidthCss])

  const show = useCallback(() => {
    clearTimer()
    timerRef.current = window.setTimeout(() => {
      timerRef.current = 0
      setOpen(true)
    }, Math.max(0, delay))
  }, [clearTimer, delay])

  const hide = useCallback(() => {
    clearTimer()
    setOpen(false)
  }, [clearTimer])

  useLayoutEffect(() => {
    if (!open) return
    place()
  }, [open, place, content])

  useEffect(() => {
    if (!open) return
    const onViewport = () => place()
    window.addEventListener('resize', onViewport)
    window.addEventListener('scroll', onViewport, true)
    return () => {
      window.removeEventListener('resize', onViewport)
      window.removeEventListener('scroll', onViewport, true)
    }
  }, [open, place])

  useEffect(() => clearTimer, [clearTimer])

  return (
    <span
      ref={hostRef}
      className="hover-tip-host"
      onMouseEnter={show}
      onMouseLeave={hide}
      onFocus={show}
      onBlur={hide}
      onClickCapture={hide}
    >
      {children}
      {open &&
        content &&
        createPortal(
          <div
            ref={tipRef}
            className={`liquid-hover-tip placement-${placement}`}
            role="tooltip"
            style={style}
          >
            {content}
          </div>,
          document.body,
        )}
    </span>
  )
}
