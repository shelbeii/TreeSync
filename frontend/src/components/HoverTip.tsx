import React, { useCallback, useEffect, useId, useLayoutEffect, useRef, useState } from 'react'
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
  const tipId = useId()
  const hostRef = useRef<HTMLSpanElement | null>(null)
  const tipRef = useRef<HTMLDivElement | null>(null)
  const timerRef = useRef<number>(0)
  const rafRef = useRef<number>(0)
  const lastLayoutRef = useRef<{
    left: number
    top: number
    arrowLeft: number
    placement: 'top' | 'bottom'
    maxWidth: string
  } | null>(null)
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
    // Auto-dismiss when the trigger scrolls completely out of the viewport instead of pinning orphan tips.
    if (rect.bottom < 0 || rect.top > viewportH || rect.right < 0 || rect.left > viewportW) {
      setOpen(false)
      return
    }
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

    const roundedLeft = Math.round(left)
    const roundedTop = Math.round(top)
    const roundedArrowLeft = Math.round(arrowLeft)
    const prev = lastLayoutRef.current
    if (
      prev &&
      prev.left === roundedLeft &&
      prev.top === roundedTop &&
      prev.arrowLeft === roundedArrowLeft &&
      prev.placement === nextPlacement &&
      prev.maxWidth === maxWidthCss
    ) {
      return
    }
    lastLayoutRef.current = {
      left: roundedLeft,
      top: roundedTop,
      arrowLeft: roundedArrowLeft,
      placement: nextPlacement,
      maxWidth: maxWidthCss,
    }

    setPlacement(nextPlacement)
    setStyle({
      left: `${roundedLeft}px`,
      top: `${roundedTop}px`,
      maxWidth: maxWidthCss,
      opacity: 1,
      '--tip-arrow-left': `${roundedArrowLeft}px`,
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
    if (!open) {
      lastLayoutRef.current = null
      return
    }
    place()
  }, [open, place])

  useEffect(() => {
    if (!open) return
    const onViewport = () => {
      if (rafRef.current) return
      rafRef.current = window.requestAnimationFrame(() => {
        rafRef.current = 0
        place()
      })
    }
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.stopPropagation()
        setOpen(false)
      }
    }
    window.addEventListener('resize', onViewport, { passive: true })
    window.addEventListener('scroll', onViewport, { capture: true, passive: true })
    window.addEventListener('keydown', onKeyDown, true)
    return () => {
      if (rafRef.current) {
        window.cancelAnimationFrame(rafRef.current)
        rafRef.current = 0
      }
      window.removeEventListener('resize', onViewport)
      window.removeEventListener('scroll', onViewport, true)
      window.removeEventListener('keydown', onKeyDown, true)
    }
  }, [open, place])

  useEffect(() => clearTimer, [clearTimer])

  return (
    <span
      ref={hostRef}
      className="hover-tip-host"
      aria-describedby={open && content ? tipId : undefined}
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
            id={tipId}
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
