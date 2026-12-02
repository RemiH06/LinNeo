import { useState } from 'react'
import { Link } from 'react-router'
import { api } from '../api/client'
import SiteHeader from '../components/SiteHeader'
import { hrefOf, RANK_ES } from '../components/TaxonCard'
import { usePageTitle } from '../hooks/usePageTitle'
import '../theme/species.css'

// Preguntas libres sobre el grafo (S8, RF-07). Privada: Cloudflare Access protege la ruta y la
// API. Sin enlace desde el sitio y fuera del sitemap. La respuesta la escribe un modelo local
// solo con los hechos de las fichas que cita; las citas se verifican en la API.

const EXAMPLES = ['¿Qué come el jaguar?', '¿Cuántos cromosomas tiene el ser humano?',
  '¿Qué plantas poliniza la abeja melífera?', '¿En qué rango se separan el león y el jaguar?']

export default function Ask() {
  usePageTitle('Preguntar')
  const [q, setQ] = useState('')
  const [state, setState] = useState({ loading: false, error: null, result: null, asked: '' })

  const submit = async (question) => {
    const text = question.trim()
    if (text.length < 3 || state.loading) return
    setState({ loading: true, error: null, result: null, asked: text })
    try {
      setState({ loading: false, error: null, result: await api.ask(text), asked: text })
    } catch (e) {
      const error = e.status === 403 ? 'Esta página es privada: entra con tu sesión de Cloudflare Access.'
        : e.status === 503 ? `El modelo está ocupado o apagado; intenta de nuevo${e.retryAfter ? ` en ${e.retryAfter} s` : ''}.`
          : e.status === 404 ? 'Las preguntas no están activas en este servidor.'
            : `No se pudo responder: ${e.message}`
      setState({ loading: false, error, result: null, asked: text })
    }
  }

  const r = state.result
  return (
    <div className="folio">
      <SiteHeader />
      <header className="taxon-head">
        <p className="taxon-rank">Privado</p>
        <h1>Preguntar al grafo</h1>
        <p className="margin-note">Un modelo local responde solo con lo que dicen las fichas que cita. Si el grafo no lo sabe, lo dice.</p>
      </header>
      <main className="ask">
        <form onSubmit={(e) => { e.preventDefault(); submit(q) }}>
          <label htmlFor="ask-q">Pregunta</label>
          <div className="ask-row">
            <input id="ask-q" type="text" value={q} maxLength={300} onChange={(e) => setQ(e.target.value)}
              placeholder="¿Qué come el jaguar?" autoComplete="off" />
            <button type="submit" className="ctl" disabled={state.loading || q.trim().length < 3}>Preguntar</button>
          </div>
        </form>
        {!state.asked && (
          <ul className="ask-examples" aria-label="Ejemplos">
            {EXAMPLES.map((x) => <li key={x}><button type="button" className="ctl" onClick={() => { setQ(x); submit(x) }}>{x}</button></li>)}
          </ul>
        )}
        <div aria-live="polite">
          {state.loading && <p className="margin-note">Pensando… (de 3 a 15 s)</p>}
          {state.error && <p className="taxon-error" role="alert">{state.error}</p>}
          {r && (
            <section className="ask-answer" aria-labelledby="ask-r">
              <h2 id="ask-r" className="folio-h2">{state.asked}</h2>
              <p>{r.answer}</p>
              {r.citations.length > 0 && (
                <p className="margin-note">Según {r.citations.map((c, i) => (
                  <span key={c.key}>{i > 0 && ', '}<Link to={hrefOf(c)} className="taxon-name">{c.name}</Link> ({(RANK_ES[c.rank] || c.rank).toLowerCase()})</span>
                ))} · {r.seconds} s</p>
              )}
              {r.not_found && r.citations.length === 0 && <p className="margin-note">Sin fichas que lo respalden.</p>}
            </section>
          )}
        </div>
      </main>
    </div>
  )
}
