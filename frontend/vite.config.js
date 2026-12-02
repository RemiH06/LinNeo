import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  server: {
    // 5135 (35 = carpeta) para no chocar con otros Vite en 5173; ver 48.SkillShot/PORTS.md
    port: 5135,
    strictPort: true,
    // Proxy a la API para evitar problemas de CORS en desarrollo
    // LINNEO_PROD=http://localhost:8036: la API de producción por túnel (Caddy ya quita /api).
    proxy: {
      '/api': process.env.LINNEO_PROD
        ? { target: process.env.LINNEO_PROD, changeOrigin: true }
        : { target: 'http://localhost:8035', changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, '') },
      // Como el Caddy de producción: grabaciones de xeno-canto por el mismo origen.
      // En prod las miniaturas salen de la caché de Bakery (ops/miniaturas.conf); aquí, directo de Commons.
      '/img/commons': { target: 'https://upload.wikimedia.org', changeOrigin: true, rewrite: (p) => p.replace(/^\/img\/commons/, '/wikipedia/commons') },
      '^/xc/[0-9]+/download$': { target: 'https://xeno-canto.org', changeOrigin: true, rewrite: (p) => p.replace(/^\/xc/, '') },
    },
  },
})