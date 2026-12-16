import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  build: {
    rollupOptions: {
      output: {
        manualChunks(id) {
          if (!id.includes('node_modules')) return undefined
          if (id.includes('/recharts/') || id.includes('/d3-')) return 'charts'
          if (id.includes('/react-dom/') || id.includes('/react/')) return 'react-vendor'
          return undefined
        },
      },
    },
  },
  server: {
    proxy: { '/api': 'http://localhost:8000' },
  },
})
