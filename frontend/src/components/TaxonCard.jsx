import { Link } from 'react-router'
import { IUCN } from '../api/client'

// Ficha científica compacta de un hijo (lámina, país, parientes): rango, nombre,
// nombre común, UICN y qué contenido hay. Solo con lo que ya trae la API: en
// especies, sus conteos; en taxones superiores, cuántas especies y qué parte
// tiene cada contenido. Toda la ficha es el enlace (::after del nombre).
export const RANK_ES = {
  biota: 'Biota', domain: 'Dominio', kingdom: 'Reino', phylum: 'Filo', class: 'Clase',
  order: 'Orden', family: 'Familia', genus: 'Género', species: 'Especie',
}
const THREATENED = new Set(['VU', 'EN', 'CR', 'EW', 'EX'])
const fmt = (n) => (n ?? 0).toLocaleString('es-MX')
const plural = (n, one, many) => `${fmt(n)} ${n === 1 ? one : many}`
export const hrefOf = (t) => (t.rank === 'species' ? `/species/${t.key}` : `/taxon/${t.rank}/${t.key}`)

function speciesMeta(f = {}) {
  return [
    f.images > 0 && plural(f.images, 'lámina', 'láminas'),
    f.descriptions > 0 && 'texto',
    f.sounds > 0 && plural(f.sounds, 'grabación', 'grabaciones'),
    f.countries > 0 && plural(f.countries, 'país', 'países'),
  ].filter(Boolean)
}

function taxonMeta(f = {}) {
  if (!f.species) return []
  const share = (n) => Math.max(1, Math.round((100 * n) / f.species))  // 0.4 % no es "0 %"
  return [
    f.images > 0 && `imagen ${share(f.images)} %`,
    f.descriptions > 0 && `texto ${share(f.descriptions)} %`,
    f.sounds > 0 && `sonido ${share(f.sounds)} %`,
  ].filter(Boolean)
}

// `note` reemplaza conteos y contenido (p. ej., registros de una interacción).
export default function TaxonCard({ child, current = false, note }) {
  const rank = child.rank || 'species'
  const sp = rank === 'species'
  const f = child.flags || {}
  const common = sp ? child.common_names?.[0] : null
  const meta = sp ? speciesMeta(f) : taxonMeta(f)
  return (
    <li className={`tcard${current ? ' is-current' : ''}`} data-rank={rank}>
      <p className="tcard-rank">
        <span>{RANK_ES[rank] || rank}</span>
        {sp && child.conservation && IUCN[child.conservation] && (
          <abbr className={`tcard-iucn${THREATENED.has(child.conservation) ? ' threat' : ''}`}
            title={IUCN[child.conservation].label}>{child.conservation}</abbr>
        )}
      </p>
      {current
        ? <span className="taxon-name" aria-current="page">{child.name}</span>
        : <Link className="taxon-name" to={hrefOf(child)}>{child.name}</Link>}
      {common && <p className="tcard-common">{common}</p>}
      {note && <p className="tcard-meta">{note}</p>}
      {!note && !sp && <p className="tcard-count">{f.species ? plural(f.species, 'especie', 'especies') : 'sin especies'}</p>}
      {!note && meta.length > 0 && <p className="tcard-meta">{meta.join(' · ')}</p>}
    </li>
  )
}
