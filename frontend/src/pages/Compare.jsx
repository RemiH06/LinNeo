import { useEffect, useState } from 'react'
import { Link, useSearchParams } from 'react-router'
import { api, IUCN } from '../api/client'
import { thumb } from '../api/media'
import { isoToName } from '../geo/countries'
import SiteHeader from '../components/SiteHeader'
import SearchBox from '../components/SearchBox'
import LoadingSpinner from '../components/LoadingSpinner'
import Brace from '../components/Brace'
import { usePageTitle } from '../hooks/usePageTitle'
import '../theme/compare.css'

// Comparar dos especies (RF-11): /comparar?a=<taxonID>&b=<taxonID>. El linaje se lee como
// una tabla de rangos: lo compartido ocupa las dos columnas y el último renglón compartido
// es el ancestro común más cercano. Todo sale de /species/{key}; no hay ruta propia en la API.

const RANKS = ['domain', 'kingdom', 'phylum', 'class', 'order', 'family', 'genus', 'species']
const RANK_ES = { domain: 'Dominio', kingdom: 'Reino', phylum: 'Filo', class: 'Clase', order: 'Orden', family: 'Familia', genus: 'Género', species: 'Especie' }
const fmt = (n) => (n ?? 0).toLocaleString('es-MX')
const commonEs = (s) => {
  const i = (s.common_names_languages || []).indexOf('es')
  return i >= 0 ? s.common_names[i] : s.common_names?.[0]
}

function useSpecies(key) {
  const [state, setState] = useState({ data: null, error: null, loading: false })
  useEffect(() => {
    if (!key) { setState({ data: null, error: null, loading: false }); return }
    let alive = true
    setState({ data: null, error: null, loading: true })
    api.species(key)
      .then((d) => alive && setState({ data: d, error: null, loading: false }))
      .catch((e) => alive && setState({ data: null, error: e.message, loading: false }))
    return () => { alive = false }
  }, [key])
  return state
}

function Photo({ species }) {
  const src = species.media.find((m) => m.type === 'image')?.url
  const [failed, setFailed] = useState(false)
  useEffect(() => setFailed(false), [src])
  return (
    <span className="cmp-photo">
      {src && !failed
        ? <img src={thumb(src, 500)} alt="" loading="lazy" onError={() => setFailed(true)} />
        : <span className="cmp-noimg">Sin lámina</span>}
    </span>
  )
}

function Side({ slot, state, onPick, label }) {
  const [picking, setPicking] = useState(false)
  const s = state.data
  const picker = (
    <div className="cmp-pick">
      <SearchBox inputId={`comparar-${slot}`} label={label} placeholder="Elegir una especie…"
        onPick={(r) => { setPicking(false); onPick(r.key) }} />
    </div>
  )
  if (!s) {
    return (
      <section className="cmp-side" aria-label={label}>
        {state.loading && <LoadingSpinner label="Abriendo la ficha" />}
        {state.error && <p className="taxon-error" role="alert">No se pudo cargar: {state.error}</p>}
        {!state.loading && picker}
      </section>
    )
  }
  const images = s.media.filter((m) => m.type === 'image').length
  const sounds = s.media.filter((m) => m.type === 'sound').length
  const records = (s.distribution || []).reduce((a, d) => a + (d.records || 0), 0)
  const iucn = s.conservation_overall_code
  return (
    <section className="cmp-side" aria-label={label} data-kingdom={s.kingdom}>
      <Photo species={s} />
      <h2 className="cmp-name"><Link to={`/species/${s.key}`} className="taxon-name binomial">{s.name}</Link></h2>
      {commonEs(s) && <p className="cmp-common">{commonEs(s)}</p>}
      <dl className="cmp-facts">
        <div><dt>Reino</dt><dd>{s.kingdom}</dd></div>
        <div><dt>Lista Roja UICN</dt><dd>{iucn ? `${IUCN[iucn]?.label || iucn} (${iucn})` : 'Sin evaluar'}</dd></div>
        <div><dt>Registros en GBIF</dt><dd>{fmt(records)} en {fmt(s.distribution?.length)} países</dd></div>
        <div><dt>Láminas · sonidos · textos</dt><dd>{images} · {sounds} · {s.descriptions.length}</dd></div>
      </dl>
      {picking ? picker : <button type="button" className="ctl" onClick={() => setPicking(true)}>Cambiar especie</button>}
    </section>
  )
}

function Lineage({ a, b }) {
  const at = (s, rank) => s.lineage.find((x) => x.rank === rank)
  const rows = RANKS.map((rank) => ({ rank, x: at(a, rank), y: at(b, rank) })).filter((r) => r.x || r.y)
  const shared = rows.filter((r) => r.x && r.y && r.x.key === r.y.key)
  const mrca = shared.at(-1)
  const split = rows[rows.indexOf(mrca) + 1]
  return (
    <section className="cmp-lineage" aria-labelledby="linaje">
      <h2 id="linaje" className="folio-h2">Parentesco</h2>
      <p className="cmp-verdict">
        {mrca
          ? <>Su ancestro común más cercano es {RANK_ES[mrca.rank].toLowerCase()} <Link to={`/taxon/${mrca.rank}/${mrca.x.key}`} className="taxon-name" data-rank={mrca.rank}>{mrca.x.name}</Link>{split ? <>; se separan a nivel de {RANK_ES[split.rank].toLowerCase()}.</> : '.'}</>
          : 'Solo las une Biota: son de dominios distintos.'}
      </p>
      <div className="cmp-table-wrap">
        <table className="cmp-table">
          <thead><tr><th scope="col">Rango</th><th scope="col" className="taxon-name binomial">{a.name}</th><th scope="col" className="taxon-name binomial">{b.name}</th></tr></thead>
          <tbody>
            {rows.map(({ rank, x, y }) => {
              const same = x && y && x.key === y.key
              const cell = (t) => t ? <Link to={rank === 'species' ? `/species/${t.key}` : `/taxon/${rank}/${t.key}`} className="taxon-name" data-rank={rank}>{t.name}</Link> : <span className="cmp-none">sin {RANK_ES[rank].toLowerCase()}</span>
              return (
                <tr key={rank} className={same ? 'shared' : ''} aria-current={same && rank === mrca?.rank ? 'true' : undefined}>
                  <th scope="row">{RANK_ES[rank]}</th>
                  {same ? <td colSpan={2}>{cell(x)}{rank === mrca?.rank && <span className="cmp-mark"> · ancestro común</span>}</td> : <><td>{cell(x)}</td><td>{cell(y)}</td></>}
                </tr>
              )
            })}
          </tbody>
        </table>
      </div>
    </section>
  )
}

function Range({ a, b }) {
  const map = (s) => new Map((s.distribution || []).map((d) => [d.country, d.records]))
  const ma = map(a), mb = map(b)
  const both = [...ma.keys()].filter((c) => mb.has(c)).sort((x, y) => Math.min(mb.get(y), ma.get(y)) - Math.min(mb.get(x), ma.get(x)))
  const onlyA = ma.size - both.length, onlyB = mb.size - both.length
  return (
    <section className="cmp-range" aria-labelledby="dist">
      <h2 id="dist" className="folio-h2">Distribución</h2>
      {ma.size === 0 && mb.size === 0
        ? <p className="margin-note">Ninguna de las dos tiene registros por país.</p>
        : <>
          <p>Coinciden en {fmt(both.length)} {both.length === 1 ? 'país' : 'países'}. <span className="taxon-name binomial">{a.name}</span> tiene registros en {fmt(onlyA)} más; <span className="taxon-name binomial">{b.name}</span>, en {fmt(onlyB)} más.</p>
          {both.length > 0 && (
            <Brace><ul className="cmp-countries">
              {both.slice(0, 24).map((c) => (
                <li key={c}><Link to={`/map/country/${c}`}>{isoToName(c) || c}</Link> <span>{fmt(ma.get(c))} · {fmt(mb.get(c))}</span></li>
              ))}
            </ul></Brace>
          )}
          {both.length > 24 && <p className="margin-note">Y {fmt(both.length - 24)} países más en común.</p>}
        </>}
    </section>
  )
}

export default function Compare() {
  const [params, setParams] = useSearchParams()
  const ka = params.get('a'), kb = params.get('b')
  const A = useSpecies(ka), B = useSpecies(kb)
  usePageTitle(A.data && B.data ? `${A.data.name} y ${B.data.name}` : 'Comparar especies')
  const pick = (slot) => (key) => {
    const next = new URLSearchParams(params); next.set(slot, key); setParams(next)
  }
  return (
    <div className="folio compare">
      <SiteHeader />
      <header className="taxon-head">
        <p className="taxon-rank">Comparar</p>
        <h1>{A.data && B.data ? <><span className="taxon-name binomial">{A.data.name}</span> y <span className="taxon-name binomial">{B.data.name}</span></> : 'Dos especies, lado a lado'}</h1>
        {!(A.data && B.data) && <p className="taxon-summary">Elige dos especies para ver qué las une en el árbol, dónde se registran y qué contenido tiene cada una.</p>}
      </header>
      <div className="cmp-sides">
        <Side slot="a" state={A} onPick={pick('a')} label="Primera especie" />
        <Side slot="b" state={B} onPick={pick('b')} label="Segunda especie" />
      </div>
      {A.data && B.data && (A.data.key === B.data.key
        ? <p className="margin-note">Es la misma especie dos veces; cambia una de las dos.</p>
        : <><Lineage a={A.data} b={B.data} /><Range a={A.data} b={B.data} /></>)}
    </div>
  )
}
