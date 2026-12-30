import React, {
  isValidElement,
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from 'react'
import { createPortal } from 'react-dom'
import { Check, ChevronDown } from 'lucide-react'

export interface ThemeSelectOption {
  value: string
  label: string
  disabled?: boolean
  group?: string
}

export interface ThemeSelectProps {
  value?: string | number
  defaultValue?: string | number
  options?: Array<ThemeSelectOption | string>
  children?: React.ReactNode
  onChange?: (e: { target: { value: string }; currentTarget: { value: string } }) => void
  onValueChange?: (value: string) => void
  disabled?: boolean
  placeholder?: string
  wide?: boolean
  className?: string
  style?: React.CSSProperties
  id?: string
  name?: string
  title?: string
  'aria-label'?: string
  'aria-describedby'?: string
}

interface ParsedEntry {
  kind: 'group' | 'option'
  key: string
  label: string
  value?: string
  disabled?: boolean
  optionIndex?: number
}

const OPEN_EVENT = 'treesync-theme-select:open'

function extractNodeText(node: React.ReactNode): string {
  if (node === null || node === undefined || typeof node === 'boolean') return ''
  if (typeof node === 'string' || typeof node === 'number') return String(node)
  if (Array.isArray(node)) return node.map(extractNodeText).join('')
  if (isValidElement<{ children?: React.ReactNode }>(node)) {
    return extractNodeText(node.props.children)
  }
  return ''
}

function parseChildren(
  children: React.ReactNode,
  entries: ParsedEntry[],
  flatOptions: ThemeSelectOption[],
  groupName?: string,
  groupDisabled = false,
) {
  React.Children.forEach(children, (child, idx) => {
    if (!isValidElement(child)) return
    if (child.type === React.Fragment) {
      const props = child.props as { children?: React.ReactNode }
      parseChildren(props.children, entries, flatOptions, groupName, groupDisabled)
      return
    }
    if (child.type === 'optgroup') {
      const props = child.props as { label?: string; disabled?: boolean; children?: React.ReactNode }
      const label = props.label ?? ''
      entries.push({
        kind: 'group',
        key: `grp-${entries.length}-${idx}-${label}`,
        label,
      })
      parseChildren(props.children, entries, flatOptions, label, groupDisabled || Boolean(props.disabled))
      return
    }
    if (child.type === 'option') {
      const props = child.props as {
        value?: string | number
        disabled?: boolean
        children?: React.ReactNode
      }
      const label = extractNodeText(props.children)
      const val = props.value !== undefined ? String(props.value) : label
      const optIdx = flatOptions.length
      const isDisabled = groupDisabled || Boolean(props.disabled)
      flatOptions.push({
        value: val,
        label,
        disabled: isDisabled,
        group: groupName,
      })
      entries.push({
        kind: 'option',
        key: `opt-${optIdx}-${val}`,
        label,
        value: val,
        disabled: isDisabled,
        optionIndex: optIdx,
      })
    }
  })
}

export const ThemeSelect: React.FC<ThemeSelectProps> = ({
  value,
  defaultValue,
  options,
  children,
  onChange,
  onValueChange,
  disabled = false,
  placeholder = '请选择',
  wide = false,
  className = '',
  style,
  id,
  name,
  title,
  'aria-label': ariaLabel,
  'aria-describedby': ariaDescribedBy,
}) => {
  const [internalValue, setInternalValue] = useState(() =>
    defaultValue !== undefined ? String(defaultValue) : '',
  )
  const isControlled = value !== undefined
  const currentValue = isControlled ? String(value) : internalValue

  const { entries, flatOptions } = useMemo(() => {
    const parsedEntries: ParsedEntry[] = []
    const parsedOptions: ThemeSelectOption[] = []
    if (options && options.length > 0) {
      let lastGroup: string | undefined
      options.forEach((opt, i) => {
        const normalized: ThemeSelectOption =
          typeof opt === 'string'
            ? { value: opt, label: opt }
            : {
                value: String(opt.value),
                label: opt.label ?? String(opt.value),
                disabled: opt.disabled,
                group: opt.group,
              }
        if (normalized.group && normalized.group !== lastGroup) {
          lastGroup = normalized.group
          parsedEntries.push({
            kind: 'group',
            key: `grp-${i}-${normalized.group}`,
            label: normalized.group,
          })
        }
        const optIdx = parsedOptions.length
        parsedOptions.push(normalized)
        parsedEntries.push({
          kind: 'option',
          key: `opt-${optIdx}-${normalized.value}`,
          label: normalized.label,
          value: normalized.value,
          disabled: normalized.disabled,
          optionIndex: optIdx,
        })
      })
    } else if (children) {
      parseChildren(children, parsedEntries, parsedOptions)
    }
    return { entries: parsedEntries, flatOptions: parsedOptions }
  }, [options, children])

  const currentOption = useMemo(
    () => flatOptions.find((o) => o.value === currentValue),
    [flatOptions, currentValue],
  )
  const displayLabel = currentOption ? currentOption.label : placeholder

  const [open, setOpen] = useState(false)
  const [menuMounted, setMenuMounted] = useState(false)
  const [menuClosing, setMenuClosing] = useState(false)
  const [focusedIndex, setFocusedIndex] = useState(-1)
  const [menuStyle, setMenuStyle] = useState<React.CSSProperties>({})

  const triggerRef = useRef<HTMLButtonElement | null>(null)
  const menuRef = useRef<HTMLUListElement | null>(null)
  const closeTimerRef = useRef<number | null>(null)
  const openRef = useRef(false)
  openRef.current = open
  const tokenRef = useRef({})

  const closeMenu = useCallback(() => {
    if (!openRef.current) return
    openRef.current = false
    setOpen(false)
    setMenuClosing(true)
    if (closeTimerRef.current !== null) {
      window.clearTimeout(closeTimerRef.current)
    }
    closeTimerRef.current = window.setTimeout(() => {
      setMenuMounted(false)
      setMenuClosing(false)
      closeTimerRef.current = null
    }, 200)
  }, [])

  useEffect(() => {
    return () => {
      if (closeTimerRef.current !== null) {
        window.clearTimeout(closeTimerRef.current)
      }
    }
  }, [])

  const computeMenuStyle = useCallback((): React.CSSProperties => {
    const el = triggerRef.current
    if (!el) return { position: 'fixed', zIndex: 3200 }
    const rect = el.getBoundingClientRect()
    const viewportW = window.innerWidth
    const viewportH = window.innerHeight
    const desiredWidth = Math.max(rect.width, wide ? 210 : 140)
    const width = Math.min(desiredWidth, Math.max(120, viewportW - 16))
    const left = Math.min(Math.max(8, rect.left), Math.max(8, viewportW - width - 8))
    const spaceBelow = viewportH - rect.bottom - 10
    const spaceAbove = rect.top - 10
    const openUp = spaceBelow < 220 && spaceAbove > spaceBelow
    const maxHeight = Math.max(120, Math.min(260, (openUp ? spaceAbove : spaceBelow) - 8))

    return {
      position: 'fixed',
      left: `${left}px`,
      width: `${width}px`,
      maxHeight: `${maxHeight}px`,
      zIndex: 3200,
      transformOrigin: openUp ? 'center bottom' : 'center top',
      '--select-dir': openUp ? -1 : 1,
      ...(openUp
        ? { bottom: `${viewportH - rect.top + 6}px`, top: 'auto' }
        : { top: `${rect.bottom + 6}px`, bottom: 'auto' }),
    } as React.CSSProperties
  }, [wide])

  const positionMenu = useCallback(() => {
    if (!triggerRef.current) return
    setMenuStyle(computeMenuStyle())
  }, [computeMenuStyle])

  const openMenu = useCallback(() => {
    if (disabled) return
    document.dispatchEvent(new CustomEvent(OPEN_EVENT, { detail: tokenRef.current }))
    if (closeTimerRef.current !== null) {
      window.clearTimeout(closeTimerRef.current)
      closeTimerRef.current = null
    }
    const idx = flatOptions.findIndex((o) => o.value === currentValue && !o.disabled)
    setFocusedIndex(idx >= 0 ? idx : flatOptions.findIndex((o) => !o.disabled))
    setMenuStyle(computeMenuStyle())
    setMenuClosing(false)
    setMenuMounted(true)
    setOpen(true)
  }, [disabled, flatOptions, currentValue, computeMenuStyle])

  const toggle = useCallback(
    (e: React.MouseEvent) => {
      e.preventDefault()
      e.stopPropagation()
      if (disabled) return
      if (open) closeMenu()
      else openMenu()
    },
    [disabled, open, closeMenu, openMenu],
  )

  const pick = useCallback(
    (nextVal: string, optDisabled?: boolean) => {
      if (optDisabled) return
      if (!isControlled) setInternalValue(nextVal)
      closeMenu()
      if (nextVal !== currentValue) {
        onValueChange?.(nextVal)
        onChange?.({ target: { value: nextVal }, currentTarget: { value: nextVal } })
      }
      triggerRef.current?.focus({ preventScroll: true })
    },
    [isControlled, closeMenu, currentValue, onValueChange, onChange],
  )

  useLayoutEffect(() => {
    if (!open) return
    positionMenu()
  }, [open, positionMenu, flatOptions.length])

  // Scroll only the dropdown menu container itself (never call scrollIntoView,
  // which scrolls the outer document viewport on fixed portals in Chromium).
  useLayoutEffect(() => {
    if (!open || !menuRef.current) return
    const menu = menuRef.current
    if (menu.scrollHeight <= menu.clientHeight) return
    const activeEl = menu.querySelector<HTMLElement>('[data-active="true"]')
    if (!activeEl) return
    const targetTop = activeEl.offsetTop - (menu.clientHeight - activeEl.offsetHeight) / 2
    menu.scrollTop = Math.max(0, targetTop)
  }, [open])

  useEffect(() => {
    if (disabled && open) closeMenu()
  }, [disabled, open, closeMenu])

  useEffect(() => {
    if (!open) return
    const onDocPointerDown = (event: PointerEvent) => {
      const target = event.target as Node | null
      if (target && triggerRef.current?.contains(target)) return
      if (target && menuRef.current?.contains(target)) return
      closeMenu()
    }
    const onPeerOpen = (event: Event) => {
      const detail = (event as CustomEvent).detail
      if (detail !== tokenRef.current) closeMenu()
    }
    const onViewportChange = (event: Event) => {
      // Don't reposition if scrolling inside the dropdown menu itself
      if (event.type === 'scroll' && menuRef.current && event.target instanceof Node && menuRef.current.contains(event.target)) {
        return
      }
      const rect = triggerRef.current?.getBoundingClientRect()
      if (rect && (rect.bottom < 0 || rect.top > window.innerHeight)) {
        closeMenu()
        return
      }
      positionMenu()
    }
    const onEscapeCapture = (event: KeyboardEvent) => {
      if (event.key === 'Escape') {
        event.preventDefault()
        event.stopPropagation()
        closeMenu()
        triggerRef.current?.focus({ preventScroll: true })
      }
    }
    document.addEventListener('pointerdown', onDocPointerDown)
    document.addEventListener(OPEN_EVENT, onPeerOpen)
    window.addEventListener('keydown', onEscapeCapture, true)
    window.addEventListener('resize', onViewportChange)
    window.addEventListener('scroll', onViewportChange, true)
    return () => {
      document.removeEventListener('pointerdown', onDocPointerDown)
      document.removeEventListener(OPEN_EVENT, onPeerOpen)
      window.removeEventListener('keydown', onEscapeCapture, true)
      window.removeEventListener('resize', onViewportChange)
      window.removeEventListener('scroll', onViewportChange, true)
    }
  }, [open, closeMenu, positionMenu])

  const findNextEnabled = (start: number, step: 1 | -1): number => {
    if (!flatOptions.length) return -1
    let idx = start
    for (let i = 0; i < flatOptions.length; i++) {
      idx = (idx + step + flatOptions.length) % flatOptions.length
      if (!flatOptions[idx].disabled) return idx
    }
    return -1
  }

  const scrollOptionIndexIntoMenu = useCallback((idx: number) => {
    const menu = menuRef.current
    if (!menu || idx < 0 || menu.scrollHeight <= menu.clientHeight) return
    const item = menu.querySelector<HTMLElement>(`[data-option-index="${idx}"]`)
    if (!item) return
    const itemTop = item.offsetTop
    const itemBottom = itemTop + item.offsetHeight
    const viewTop = menu.scrollTop
    const viewBottom = viewTop + menu.clientHeight
    if (itemTop < viewTop) {
      menu.scrollTop = Math.max(0, itemTop - 6)
    } else if (itemBottom > viewBottom) {
      menu.scrollTop = itemBottom - menu.clientHeight + 6
    }
  }, [])

  useEffect(() => {
    if (!open) return
    if (focusedIndex >= flatOptions.length || (focusedIndex >= 0 && flatOptions[focusedIndex]?.disabled)) {
      const fallback = flatOptions.findIndex((o) => !o.disabled)
      setFocusedIndex(fallback)
    }
  }, [open, flatOptions, focusedIndex])

  const handleKeyDown = (event: React.KeyboardEvent<HTMLButtonElement>) => {
    if (disabled) return
    if (event.key === 'Tab') {
      if (open) closeMenu()
      return
    }
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End', 'Enter', ' ', 'Escape'].includes(event.key)) return
    if (event.key === 'Escape') {
      if (open) {
        event.preventDefault()
        event.stopPropagation()
        event.nativeEvent.stopPropagation()
        closeMenu()
      }
      return
    }
    event.preventDefault()
    if (!open) {
      openMenu()
      return
    }
    if (!flatOptions.length) return
    if (event.key === 'ArrowDown') {
      const next = findNextEnabled(focusedIndex < 0 ? -1 : focusedIndex, 1)
      setFocusedIndex(next)
      scrollOptionIndexIntoMenu(next)
    } else if (event.key === 'ArrowUp') {
      const next = findNextEnabled(focusedIndex < 0 ? 0 : focusedIndex, -1)
      setFocusedIndex(next)
      scrollOptionIndexIntoMenu(next)
    } else if (event.key === 'Home') {
      const next = flatOptions.findIndex((o) => !o.disabled)
      setFocusedIndex(next)
      scrollOptionIndexIntoMenu(next)
    } else if (event.key === 'End') {
      for (let i = flatOptions.length - 1; i >= 0; i--) {
        if (!flatOptions[i].disabled) {
          setFocusedIndex(i)
          scrollOptionIndexIntoMenu(i)
          break
        }
      }
    } else if (event.key === 'Enter' || event.key === ' ') {
      const target = flatOptions[focusedIndex]
      if (target && !target.disabled) {
        pick(target.value, target.disabled)
      }
    }
  }

  // Detect compact size from className (e.g. pagination-size / pagination-select)
  const isCompact = /\bpagination-(size|select)\b/.test(className)
  const listboxId = useId()
  const activeOptionId = open && focusedIndex >= 0 && focusedIndex < flatOptions.length
    ? `${listboxId}-opt-${focusedIndex}`
    : undefined

  return (
    <div
      className={`theme-select ${open ? 'open' : ''} ${disabled ? 'disabled' : ''} ${wide ? 'wide' : ''} ${isCompact ? 'compact' : ''} ${className}`.trim()}
      style={style}
    >
      {name && <input type="hidden" name={name} value={currentValue} />}
      <button
        ref={triggerRef}
        id={id}
        type="button"
        role="combobox"
        className="theme-select-trigger"
        disabled={disabled}
        title={title || displayLabel}
        aria-label={ariaLabel}
        aria-describedby={ariaDescribedBy}
        aria-expanded={open}
        aria-haspopup="listbox"
        aria-controls={open ? listboxId : undefined}
        aria-activedescendant={activeOptionId}
        onClick={toggle}
        onKeyDown={handleKeyDown}
      >
        <span className={`theme-select-value ${!currentOption ? 'is-placeholder' : ''}`}>
          {displayLabel}
        </span>
        <ChevronDown size={14} className="theme-select-chevron" aria-hidden="true" />
      </button>

      {menuMounted &&
        createPortal(
          <ul
            ref={menuRef}
            id={listboxId}
            className={`theme-select-menu ${menuClosing ? 'leaving' : 'entering'}`}
            role="listbox"
            aria-label={ariaLabel || title || '选项列表'}
            style={menuStyle}
            onMouseDown={(e) => {
              e.preventDefault()
              e.stopPropagation()
            }}
            onClick={(e) => e.stopPropagation()}
          >
            {entries.length === 0 ? (
              <li className="theme-select-empty" role="option" aria-disabled="true" aria-selected="false">暂无可选项</li>
            ) : (
              entries.map((entry) => {
                if (entry.kind === 'group') {
                  return (
                    <li key={entry.key} className="theme-select-group" role="presentation">
                      {entry.label}
                    </li>
                  )
                }
                const isSelected = entry.value === currentValue
                const isFocused = entry.optionIndex === focusedIndex
                return (
                  <li
                    key={entry.key}
                    id={`${listboxId}-opt-${entry.optionIndex}`}
                    role="option"
                    aria-selected={isSelected}
                    aria-disabled={entry.disabled || undefined}
                    data-active={isSelected ? 'true' : undefined}
                    data-option-index={entry.optionIndex}
                    className={`theme-select-option ${isSelected ? 'active' : ''} ${isFocused ? 'focused' : ''} ${entry.disabled ? 'disabled' : ''}`.trim()}
                    onMouseEnter={() => {
                      if (!entry.disabled && entry.optionIndex !== undefined) {
                        setFocusedIndex(entry.optionIndex)
                      }
                    }}
                    onClick={(e) => {
                      e.stopPropagation()
                      if (entry.value !== undefined) pick(entry.value, entry.disabled)
                    }}
                  >
                    <span className="theme-select-option-label">{entry.label}</span>
                    {isSelected && <Check size={13} className="theme-select-check" aria-hidden="true" />}
                  </li>
                )
              })
            )}
          </ul>,
          document.body,
        )}
    </div>
  )
}
