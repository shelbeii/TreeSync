import React from 'react'

interface State {
  hasError: boolean
  message: string
}

export class ErrorBoundary extends React.Component<{ children: React.ReactNode }, State> {
  state: State = { hasError: false, message: '' }

  static getDerivedStateFromError(error: Error): State {
    return { hasError: true, message: error?.message || '页面渲染发生未知异常' }
  }

  componentDidCatch(error: Error, info: React.ErrorInfo) {
    console.error('[TreeSync UI] Uncaught render error:', error, info)
  }

  render() {
    if (this.state.hasError) {
      return (
        <div
          style={{
            minHeight: '100vh',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            padding: 24,
            background: '#f8fafc',
            color: '#0f172a',
          }}
        >
          <div
            style={{
              maxWidth: 460,
              width: '100%',
              background: '#fff',
              border: '1px solid #e2e8f0',
              borderRadius: 12,
              padding: 24,
              boxShadow: '0 8px 24px rgba(15, 23, 42, 0.08)',
            }}
          >
            <h2 style={{ margin: '0 0 8px', fontSize: 18 }}>控制台页面发生异常</h2>
            <p style={{ margin: '0 0 16px', fontSize: 13.5, color: '#475569', lineHeight: 1.6 }}>
              {this.state.message}
            </p>
            <div style={{ display: 'flex', gap: 10 }}>
              <button
                type="button"
                className="btn btn-primary"
                onClick={() => this.setState({ hasError: false, message: '' })}
              >
                重试当前页面
              </button>
              <button type="button" className="btn" onClick={() => window.location.reload()}>
                刷新控制台
              </button>
            </div>
          </div>
        </div>
      )
    }
    return this.props.children
  }
}
