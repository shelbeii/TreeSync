import React from 'react'
import { Loader2 } from 'lucide-react'

export const Spinner: React.FC<{ size?: number; color?: string }> = ({ size = 14, color }) => (
  <Loader2 size={size} className="spin" color={color} style={{ flexShrink: 0 }} />
)

export const TopProgressBar: React.FC<{ active: boolean }> = ({ active }) => {
  if (!active) return null
  return (
    <div className="top-progress-track" role="progressbar" aria-busy="true" aria-label="加载中">
      <div className="top-progress-bar" />
    </div>
  )
}

export const LoadingBanner: React.FC<{ text: string; subtext?: string }> = ({ text, subtext }) => (
  <div className="loading-banner" role="status" aria-live="polite">
    <Spinner size={18} color="var(--cyan)" />
    <div>
      <div style={{ fontWeight: 600, color: 'var(--cyan-soft)', fontSize: 13 }}>{text}</div>
      {subtext && <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 2 }}>{subtext}</div>}
    </div>
  </div>
)

export const TableSkeleton: React.FC<{ rows?: number; cols?: number }> = ({ rows = 4, cols = 6 }) => (
  <>
    {Array.from({ length: rows }).map((_, rIdx) => (
      <tr key={rIdx}>
        {Array.from({ length: cols }).map((__, cIdx) => (
          <td key={cIdx}>
            <div
              className="skeleton-bar"
              style={{
                width: `${cIdx === 0 ? 70 : cIdx === cols - 1 ? 55 : 65 + ((rIdx * 13 + cIdx * 19) % 30)}%`,
                height: 14,
              }}
            />
          </td>
        ))}
      </tr>
    ))}
  </>
)

export const CardSkeleton: React.FC<{ count?: number }> = ({ count = 4 }) => (
  <div className="grid-2">
    {Array.from({ length: count }).map((_, i) => (
      <div className="card" key={i} style={{ marginBottom: 0 }}>
        <div className="card-header">
          <div className="skeleton-bar" style={{ width: '42%', height: 16 }} />
          <div className="skeleton-bar" style={{ width: 64, height: 18, borderRadius: 999 }} />
        </div>
        <div className="card-body" style={{ display: 'grid', gap: 10 }}>
          <div className="skeleton-bar" style={{ width: '92%', height: 14 }} />
          <div className="skeleton-bar" style={{ width: '78%', height: 14 }} />
          <div className="skeleton-bar" style={{ width: '85%', height: 14 }} />
        </div>
      </div>
    ))}
  </div>
)
