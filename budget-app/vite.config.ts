import path from 'node:path'
import tailwindcss from '@tailwindcss/vite'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vitest/config'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: { alias: { '@': path.resolve(import.meta.dirname, './src') }, dedupe: ['react', 'react-dom'] },
  // in sviluppo @base-ui/react finiva con una sua copia di React ("Invalid hook call")
  optimizeDeps: { include: ['react', 'react-dom', 'react-dom/client', 'react/jsx-runtime', 'react/jsx-dev-runtime', '@base-ui/react/button'] },
  test: { include: ['src/**/*.test.ts'] },
})
