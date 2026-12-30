import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  build: {
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (id.includes('node_modules/react/') || id.includes('node_modules/react-dom/') || id.includes('node_modules/scheduler/')) {
            return 'vendor-react'
          }
          if (id.includes('node_modules/lucide-react/')) {
            return 'vendor-icons'
          }
          if (id.includes('node_modules/elkjs/')) {
            return 'vendor-elk'
          }
          if (id.includes('node_modules/@xyflow/')) {
            return 'vendor-graph'
          }
        },
      },
    },
  },
  server: {
    port: 5173,
    proxy: {
      '/api': process.env.VITE_API_PROXY || 'http://127.0.0.1:8080',
      '/metrics': process.env.VITE_API_PROXY || 'http://127.0.0.1:8080',
      '/healthz': process.env.VITE_API_PROXY || 'http://127.0.0.1:8080',
    },
  },
})
