import { useNavigate } from 'react-router'
import { LOGO_VIEWBOX, LOGO_MARKUP } from './logoMark'

// Logo en la cabeza de página; lleva al inicio (Shui). El SVG va en línea para que sus
// colores salgan del tema (systema.css, .linneo-logo); el nombre accesible es "LinNeo".
export default function LinNeoLogo() {
  const navigate = useNavigate()
  return (
    <a href="/" className="linneo-logo" aria-label="LinNeo, ir al inicio"
      onClick={(e) => { e.preventDefault(); navigate('/') }}>
      <svg viewBox={LOGO_VIEWBOX} aria-hidden="true" focusable="false"
        dangerouslySetInnerHTML={{ __html: LOGO_MARKUP }} />
    </a>
  )
}
