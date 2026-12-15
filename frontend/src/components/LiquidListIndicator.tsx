import React, { useEffect, useRef, useState } from 'react'

interface LiquidListIndicatorProps {
  index: number
  itemHeight?: string
  gap?: string
  radius?: string
  className?: string
}

export const LiquidListIndicator: React.FC<LiquidListIndicatorProps> = ({
  index,
  itemHeight = '44px',
  gap = '6px',
  radius = '12px',
  className = '',
}) => {
  const prevIndexRef = useRef(index)
  const timerRef = useRef<number | null>(null)
  const [ready, setReady] = useState(false)
  const [moving, setMoving] = useState(false)

  // Enable smooth CSS transform transition only after first paint so initial
  // mount snaps directly to the active item without sliding from index 0.
  useEffect(() => {
    const raf = window.requestAnimationFrame(() => setReady(true))
    return () => window.cancelAnimationFrame(raf)
  }, [])

  useEffect(() => {
    const prev = prevIndexRef.current
    if (index === prev) return
    prevIndexRef.current = index
    setMoving(true)
    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current)
    }
    timerRef.current = window.setTimeout(() => {
      setMoving(false)
      timerRef.current = null
    }, 300)
  }, [index])

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current)
      }
    }
  }, [])

  if (index < 0) return null

  const style = {
    '--liquid-list-index': Math.max(index, 0),
    '--liquid-list-height': itemHeight,
    '--liquid-list-gap': gap,
    '--liquid-list-radius': radius,
  } as React.CSSProperties

  return (
    <span
      className={`liquid-list-indicator ${ready ? 'ready' : ''} ${moving ? 'moving' : ''} ${className}`.trim()}
      style={style}
      aria-hidden="true"
    >
      <i />
    </span>
  )
}
