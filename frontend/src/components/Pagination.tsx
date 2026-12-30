import React from 'react'
import { ChevronLeft, ChevronRight } from 'lucide-react'
import { ThemeSelect } from './ThemeSelect'

export interface PaginationProps {
  page: number
  pageSize: number
  total: number
  loading?: boolean
  pageSizeOptions?: number[]
  /** Optional cap on browsable items (e.g. federated all-node window of 1000). */
  maxBrowsableTotal?: number
  unitLabel?: string
  note?: string
  onPageChange: (nextPage: number) => void
  onPageSizeChange?: (nextSize: number) => void
}

function buildPageNumbers(current: number, totalPages: number): Array<number | 'ellipsis'> {
  if (totalPages <= 7) {
    return Array.from({ length: totalPages }, (_, i) => i + 1)
  }
  const pages: Array<number | 'ellipsis'> = [1]
  let start = Math.max(2, current - 1)
  let end = Math.min(totalPages - 1, current + 1)
  if (current <= 3) {
    start = 2
    end = 4
  } else if (current >= totalPages - 2) {
    start = totalPages - 3
    end = totalPages - 1
  }
  if (start > 2) pages.push('ellipsis')
  for (let p = start; p <= end; p++) pages.push(p)
  if (end < totalPages - 1) pages.push('ellipsis')
  pages.push(totalPages)
  return pages
}

export const Pagination: React.FC<PaginationProps> = ({
  page,
  pageSize,
  total,
  loading = false,
  pageSizeOptions = [10, 20, 50, 100],
  maxBrowsableTotal,
  unitLabel = '条',
  note,
  onPageChange,
  onPageSizeChange,
}) => {
  if (total <= 0) return null

  const safePageSize = Math.max(1, pageSize)
  const effectiveTotal =
    typeof maxBrowsableTotal === 'number' && maxBrowsableTotal > 0 ? Math.min(total, maxBrowsableTotal) : total
  const totalPages = Math.max(1, Math.ceil(effectiveTotal / safePageSize))
  const safePage = Math.min(Math.max(1, page), totalPages)
  const startIdx = (safePage - 1) * safePageSize + 1
  const endIdx = Math.min(safePage * safePageSize, effectiveTotal)
  const pageButtons = buildPageNumbers(safePage, totalPages)

  return (
    <div className="pagination-bar">
      <div className="pagination-info">
        <span>
          共 <strong>{total.toLocaleString()}</strong> {unitLabel}
        </span>
        <span className="pagination-sep">·</span>
        <span>
          当前第 {startIdx.toLocaleString()}–{endIdx.toLocaleString()} {unitLabel}
        </span>
        {note && (
          <>
            <span className="pagination-sep">·</span>
            <span className="pagination-note">{note}</span>
          </>
        )}
      </div>

      <div className="pagination-controls">
        {onPageSizeChange && (
          <div className="pagination-size">
            <span>每页</span>
            <ThemeSelect
              className="select pagination-select"
              value={pageSize}
              disabled={loading}
              aria-label="每页显示条数"
              onChange={(e) => onPageSizeChange(Number(e.target.value))}
            >
              {pageSizeOptions.map((opt) => (
                <option key={opt} value={opt}>
                  {opt} {unitLabel}
                </option>
              ))}
            </ThemeSelect>
          </div>
        )}

        <div className="pagination-pages">
          <button
            type="button"
            className="btn btn-sm pagination-btn"
            disabled={loading || safePage <= 1}
            onClick={() => onPageChange(safePage - 1)}
            aria-label="上一页"
          >
            <ChevronLeft size={13} /> 上一页
          </button>

          {pageButtons.map((item, idx) =>
            item === 'ellipsis' ? (
              <span key={`e-${idx}`} className="pagination-ellipsis">
                …
              </span>
            ) : (
              <button
                key={item}
                type="button"
                className={`btn btn-sm pagination-num ${item === safePage ? 'btn-primary' : ''}`}
                disabled={loading || item === safePage}
                aria-current={item === safePage ? 'page' : undefined}
                onClick={() => onPageChange(item)}
              >
                {item}
              </button>
            ),
          )}

          <button
            type="button"
            className="btn btn-sm pagination-btn"
            disabled={loading || safePage >= totalPages}
            onClick={() => onPageChange(safePage + 1)}
            aria-label="下一页"
          >
            下一页 <ChevronRight size={13} />
          </button>
        </div>
      </div>
    </div>
  )
}
