import { useEffect, useRef, useState } from 'react'
import { useNavigate } from 'react-router'
import { useTheme } from '../theme/ThemeContext'
import { currentPageKeys, isTyping, runEscape } from '../hooks/useKeyboardShortcuts'

const GLOBAL = [
  ['/', 'Buscar'],
  ['?', 'Esta ayuda'],
  ['n', 'Cambiar entre día y noche'],
  ['h', 'Ir al inicio'],
  ['m', 'Ir al mapa'],
  ['Esc', 'Cerrar el visor o el reproductor; en el mapa, volver al nivel anterior'],
]

// Atajos globales y su ayuda (un <dialog> nativo: atrapa el foco y cierra con Esc).
export default function Shortcuts() {
  const navigate = useNavigate()
  const { toggle } = useTheme()
  const dialog = useRef(null)
  const [page, setPage] = useState([])

  useEffect(() => {
    const onKey = (e) => {
      if (e.defaultPrevented || e.ctrlKey || e.metaKey || e.altKey || isTyping(e.target)) return
      if (dialog.current?.open) return
      if (e.key === 'Escape') { if (runEscape()) e.preventDefault(); return }
      if (document.querySelector('[aria-modal="true"]')) return  // con el visor abierto, solo Esc
      const run = (fn) => { e.preventDefault(); fn() }
      switch (e.key) {
        case '?': return run(() => { setPage(currentPageKeys().filter((k) => k.label)); dialog.current.showModal() })
        case '/': return run(() => {
          const box = document.querySelector('.site-head input[role=combobox]')
          if (box) box.focus()
          else navigate('/search', { state: { focusSearch: true } })
        })
        case 'n': return run(toggle)
        case 'h': return run(() => navigate('/'))
        case 'm': return run(() => navigate('/map'))
        default: {
          const k = currentPageKeys().find((x) => x.key === e.key)
          if (k) run(k.run)
        }
      }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [navigate, toggle])

  const row = ([k, label]) => <div key={k}><dt><kbd>{k}</kbd></dt><dd>{label}</dd></div>
  return (
    <dialog ref={dialog} className="keys-help" aria-labelledby="keys-title"
      onClick={(e) => { if (e.target === dialog.current) dialog.current.close() }}>
      <h2 id="keys-title" className="folio-h2">Atajos de teclado</h2>
      <dl>{GLOBAL.map(row)}</dl>
      {page.length > 0 && <>
        <h3>En esta vista</h3>
        <dl>{page.map((k) => row([k.key === '1' ? '1–9' : k.key, k.label]))}</dl>
      </>}
      <p className="keys-note">No se activan mientras escribes en un campo.</p>
      <form method="dialog"><button type="submit" className="ctl">Cerrar</button></form>
    </dialog>
  )
}
