import { useEffect } from 'react'

// Título de la pestaña por vista: "<algo> · LinNeo", o el del sitio si aún no hay dato.
// Los bots de vista previa no corren esto: reciben su tarjeta de /api/share (Caddyfile).
const SITE = 'LinNeo · el árbol de la vida'
export function usePageTitle(title) {
  useEffect(() => {
    document.title = title ? `${title} · LinNeo` : SITE
  }, [title])
}
