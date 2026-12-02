import { useEffect, useState } from 'react'
import { Link, useNavigate } from 'react-router'
import { api, IUCN } from '../api/client'
import { licenseName, sourceName, thumb, webUrl } from '../api/media'
import { habitEs } from '../api/habit'
import { isoToName } from '../geo/countries'
import SiteHeader from '../components/SiteHeader'
import MarginMap from '../components/MarginMap'
import ImageLightbox from '../components/ImageLightbox'
import LoadingSpinner from '../components/LoadingSpinner'
import KinGraph from '../components/KinGraph'
import Interactions from '../components/Interactions'
import SoundPlayer from '../components/SoundPlayer'
import TaxonCard, { RANK_ES } from '../components/TaxonCard'
import { useSetKingdom } from '../theme/KingdomContext'
import { useElapsedTimer, formatElapsed } from '../hooks/useElapsedTimer'
import '../theme/species.css'
import { usePageTitle } from '../hooks/usePageTitle'

// Ficha de especie como página del folio: binomio con autoría, lámina, textos por
// tipo con su fuente, y al margen datos, distribución, sonidos, sinónimos y parentesco.

const TYPE_LABEL = {
  summary: 'Resumen', description: 'Descripción', diagnosis: 'Diagnosis', biology: 'Biología y ecología',
  habitat: 'Hábitat', etymology: 'Etimología', discussion: 'Discusión', habit: 'Hábito',
  distribution: 'Distribución', conservation: 'Conservación', reference: 'Referencias', type_specimen: 'Espécimen tipo',
}
const TYPE_ORDER = ['summary', 'description', 'diagnosis', 'biology', 'habitat', 'habit', 'distribution',
  'conservation', 'etymology', 'discussion', 'type_specimen', 'reference']
const LANG_ES = { es: 'español', en: 'inglés', de: 'alemán', fr: 'francés', pt: 'portugués', it: 'italiano', la: 'latín', nl: 'neerlandés', sv: 'sueco', ja: 'japonés', zh: 'chino', ru: 'ruso' }
const LANG_RANK = { es: 0, en: 1 }
const SHOWN = 4         // textos visibles por sección antes de "ver más"
const SIBLINGS = 12     // fichas de parientes antes de remitir a la lámina

// Parentesco: minigrafo y, debajo, las mismas fichas que la lámina (con su enlace accesible).
function Kinship({ species, card, rel }) {
  const { parent, grandparent: gp, siblings = [], parent_siblings: others = [] } = rel
  const lamina = (t) => `/taxon/${t.rank}/${t.key}`
  const rankLow = (t) => (RANK_ES[t.rank] || t.rank).toLowerCase()
  const more = (t, total, shown) => total > shown && <p className="kin-more"><Link to={lamina(t)}>Ver los {total.toLocaleString('es-MX')} en la lámina de {t.name}</Link></p>
  return (
    <section className="kinship" aria-labelledby="parentesco">
      <h2 id="parentesco" className="folio-h2">Parentesco</h2>
      {/* En pantallas angostas el grafo conserva su tamaño y se desplaza de lado. */}
      <div className="kin-scroll" tabIndex={0} role="region" aria-label="Minigrafo de parentesco (se desplaza de lado)">
        <KinGraph species={species} rel={rel} />
      </div>
      <div className="kin-lists">
        <div>
          <h3>Especies de <Link to={lamina(parent)} className="taxon-name binomial">{parent.name}</Link></h3>
          <ul className="cards">
            <TaxonCard child={card} current />
            {siblings.slice(0, SIBLINGS).map((c) => <TaxonCard key={c.key} child={c} />)}
          </ul>
          {more(parent, rel.siblings_total ?? siblings.length, Math.min(SIBLINGS, siblings.length))}
        </div>
        {gp && (
          <div>
            <h3>{others.length ? `Junto a ${parent.name}, en ` : `${parent.name} es el único ${rankLow(parent)} de `}<Link to={lamina(gp)}>{gp.name}</Link></h3>
            {others.length > 0 && (
              <ul className="cards">
                {others.slice(0, SIBLINGS).map((c) => <TaxonCard key={c.key} child={c} />)}
              </ul>
            )}
            {more(gp, rel.parent_siblings_total ?? others.length, Math.min(SIBLINGS, others.length))}
          </div>
        )}
      </div>
    </section>
  )
}

// Distribución (RF-09): países de más a menos registros, con la fuente que domina
// (más de la mitad) y, en plantas, el estado de WCVP.
const COUNTRIES_SHOWN = 15
const STATUS_ES = { native: 'nativa', introduced: 'introducida' }
const fmt = (n) => (n ?? 0).toLocaleString('es-MX')
function mainSource(d) {
  const half = d.records / 2
  if (d.inaturalist > half) return 'sobre todo iNaturalist'
  if (d.ebird > half) return 'sobre todo eBird'
  if (d.specimens > half) return 'sobre todo ejemplares de colección'
  if (d.observations > half) return 'sobre todo observaciones'
  return null
}
function countryItem(d) {
  const source = mainSource(d)
  return (
    <li key={d.country}>
      {isoToName(d.country) || d.country}
      <span> · {fmt(d.records)} {d.records === 1 ? 'registro' : 'registros'}</span>
      {source && <span> · {source}</span>}
      {STATUS_ES[d.status] && <span> · {STATUS_ES[d.status]}</span>}
    </li>
  )
}

// Genoma (S8, RF-03): solo valores directos de GoaT (los estimados por ancestros no llegan).
const ASSEMBLY_ES = { 'Complete Genome': 'genoma completo', Chromosome: 'cromosomas', Scaffold: 'andamios', Contig: 'contigs' }
const bases = (n) => (n >= 1e9 ? `${(n / 1e9).toLocaleString('es-MX', { maximumFractionDigits: 2 })} Gb`
  : `${(n / 1e6).toLocaleString('es-MX', { maximumFractionDigits: 1 })} Mb`)
// Cariotipo esquemático: una barra por cromosoma a escala del más largo, en el orden de NCBI.
// Las barras son decorativas (aria-hidden); la lista desplegable dice lo mismo en texto.
const KARYO_MAX = 60
function Karyotype({ k }) {
  const max = Math.max(...k.lengths)
  const shown = k.names.slice(0, KARYO_MAX)
  return (
    <figure className="karyotype">
      <div className="karyo-bars" aria-hidden="true">
        {shown.map((n, i) => (
          <span key={n + i} className="karyo-bar">
            <span style={{ height: `${Math.max(2, (100 * k.lengths[i]) / max)}%` }} />
            {shown.length <= 30 && <small>{n}</small>}
          </span>
        ))}
      </div>
      <figcaption>
        {k.names.length} cromosomas en el ensamblado <a href={`https://www.ncbi.nlm.nih.gov/datasets/genome/${k.accession}/`} target="_blank" rel="noreferrer">{k.accession}</a>
        {k.names.length > KARYO_MAX && `; se dibujan los primeros ${KARYO_MAX}`}.
      </figcaption>
      <details className="sp-names-other">
        <summary>Largo de cada cromosoma</summary>
        <ul>{k.names.map((n, i) => <li key={n + i}>{n} <span>{bases(k.lengths[i])}</span></li>)}</ul>
      </details>
    </figure>
  )
}

function Genome({ g }) {
  const rows = [
    g.genome_size && ['Tamaño del genoma', bases(g.genome_size)],
    g.chromosome_number && ['Cromosomas (2n)', g.chromosome_number],
    g.haploid_number && ['Número haploide (n)', g.haploid_number],
    g.assembly_level && ['Mejor ensamblado', `${ASSEMBLY_ES[g.assembly_level] || g.assembly_level}${g.assembly_span ? `, ${bases(g.assembly_span)}` : ''}`],
  ].filter(Boolean)
  if (!rows.length && !g.karyotype) return null
  return (
    <>
      <h2 className="folio-h2">Genoma</h2>
      {rows.length > 0 && <dl className="margin-stats">{rows.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}</dl>}
      {g.karyotype && <Karyotype k={g.karyotype} />}
      <p className="margin-note">
        Medidas directas de <a href="https://goat.genomehubs.org/" target="_blank" rel="noreferrer">GoaT</a>
        {g.ncbi && <>; <a href={`https://www.ncbi.nlm.nih.gov/datasets/genome/?taxon=${g.ncbi}`} target="_blank" rel="noreferrer">ensamblados en NCBI</a></>}
        {g.karyotype && '; cromosomas de NCBI Datasets'}.
      </p>
    </>
  )
}

const byLang = (a, b) => (LANG_RANK[a.lang] ?? 2) - (LANG_RANK[b.lang] ?? 2)
const plain = (t) => (t || '').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim()   // algunos textos del backbone traen HTML

function TextSection({ type, items }) {
  const [all, setAll] = useState(false)
  const sorted = [...items].sort(byLang)
  const shown = all ? sorted : sorted.slice(0, SHOWN)
  const isRef = type === 'reference'
  return (
    <section className={`sp-section${isRef ? ' refs' : ''}`} aria-labelledby={`sec-${type}`}>
      <h2 id={`sec-${type}`} className="folio-h2">{TYPE_LABEL[type] || type.replace(/_/g, ' ')}</h2>
      {isRef ? (
        <ol className="sp-refs">{shown.map((d, i) => <li key={i}>{plain(d.text)}</li>)}</ol>
      ) : shown.map((d, i) => (
        <div className="sp-text" key={i} lang={d.lang || undefined}>
          <p>{plain(d.text)}</p>
          <p className="sp-source">
            {d.lang && d.lang !== 'es' && <>En {LANG_ES[d.lang] || d.lang} · </>}
            {webUrl(d.url) ? <a href={webUrl(d.url)} target="_blank" rel="noreferrer">{sourceName(d.source)}</a> : <cite>{sourceName(d.source)}</cite>}
          </p>
        </div>
      ))}
      {sorted.length > SHOWN && (
        <button type="button" className="ctl" onClick={() => setAll((v) => !v)}>
          {all ? 'Mostrar menos' : `Ver ${sorted.length - SHOWN} más`}
        </button>
      )}
    </section>
  )
}

// Lámina principal: miniatura, luego el original, luego nada (nunca el ícono roto).
function Figure({ image, count, name, onOpen }) {
  const tries = [...new Set([thumb(image.url, 960), image.url])]
  const [i, setI] = useState(0)
  if (i >= tries.length) return null
  const lic = licenseName(image.license)
  return (
    <figure className="sp-figure">
      <button type="button" className="sp-figure-open" onClick={onOpen} aria-label={`Ampliar la lámina de ${name}`}>
        <img src={tries[i]} alt={`${name}${image.title ? `: ${image.title}` : ''}`} onError={() => setI((n) => n + 1)} />
      </button>
      <figcaption>
        {count > 1 ? `Lámina 1 de ${count}` : 'Lámina'}
        {' · '}{image.creator ? `${image.creator}, ` : ''}
        {webUrl(image.source_url) ? <a href={webUrl(image.source_url)} target="_blank" rel="noreferrer">{sourceName(image.source)}</a> : sourceName(image.source)}
        {lic && ` · ${lic}`}
        {' · '}<button type="button" className="ctl" onClick={onOpen}>{count > 1 ? 'Ver todas' : 'Ampliar'}</button>
      </figcaption>
    </figure>
  )
}

export default function SpeciesDetail({ speciesKey }) {
  const navigate = useNavigate()
  const [data, setData] = useState(null)
  const [error, setError] = useState(null)
  const [loading, setLoading] = useState(true)
  const [lightbox, setLightbox] = useState(null)   // índice abierto o null
  useSetKingdom(data?.kingdom)
  usePageTitle(data?.name)
  const timer = useElapsedTimer()

  useEffect(() => {
    let alive = true
    setLoading(true); setError(null); setData(null); setLightbox(null)
    timer.start()
    api.species(speciesKey)
      .then((d) => { if (alive) setData(d) })
      .catch((e) => { if (alive) setError(e.message) })
      .finally(() => { if (alive) { setLoading(false); timer.stop() } })
    return () => { alive = false }
  }, [speciesKey])

  if (loading || error || !data) {
    return (
      <div className="folio">
        <SiteHeader />
        {loading && <LoadingSpinner inline={false} timeText={formatElapsed(timer.elapsedMs)} />}
        {error && <p className="taxon-error" role="alert">No se pudo cargar la especie: {error}</p>}
      </div>
    )
  }

  const images = data.media.filter((m) => m.type === 'image')
  const sounds = data.media.filter((m) => m.type === 'sound')
  const ancestors = data.lineage.filter((a) => a.key !== data.key)
  const author = data.authorship || (data.scientific_name?.startsWith(data.name) ? data.scientific_name.slice(data.name.length).trim() : '')

  // Nombres comunes: español primero; los demás con su idioma.
  const names = (data.common_names || []).map((n, i) => ({ n, lang: data.common_names_languages?.[i] }))
  const namesEs = names.filter((x) => x.lang === 'es').map((x) => x.n)
  const namesOther = names.filter((x) => x.lang !== 'es').sort(byLang)

  const byType = {}
  for (const d of data.descriptions) (byType[d.type || 'description'] ||= []).push(d)
  const types = [...TYPE_ORDER.filter((t) => byType[t]), ...Object.keys(byType).filter((t) => !TYPE_ORDER.includes(t))]

  const dist = data.distribution || []
  const countries = [...new Set(dist.map((d) => d.country))]
  const iucn = data.conservation_overall_code
  const rel = data.relatives || {}

  return (
    <div className="folio">
      <SiteHeader />

      <header className="taxon-head" data-rank="species">
        <p className="taxon-rank">Especie{data.status && data.status !== 'accepted' ? ` · ${data.status}` : ''}</p>
        <h1 className="sp-title"><span className="taxon-name">{data.name}</span>{author && <span className="sp-author"> {author}</span>}</h1>
        <nav aria-label="Linaje">
          <ol className="lineage">
            {ancestors.map((a) => <li key={a.key}><Link to={`/taxon/${a.rank}/${a.key}`}>{a.name}</Link></li>)}
            <li aria-current="page"><span className="lineage-here taxon-name">{data.name}</span> · <span className="taxon-id" title="taxonID de GBIF">{data.key}</span></li>
          </ol>
        </nav>
        {namesEs.length > 0 && <p className="sp-names">{namesEs.join(', ')}</p>}
        {namesOther.length > 0 && (
          <details className="sp-names-other">
            <summary>Nombres en otros idiomas ({namesOther.length})</summary>
            <ul>{namesOther.map((x, i) => <li key={i} lang={x.lang}>{x.n} <span>{LANG_ES[x.lang] || x.lang}</span></li>)}</ul>
          </details>
        )}
        <p className="sp-compare"><Link to={`/comparar?a=${data.key}`}>Comparar con otra especie</Link></p>
      </header>

      <div className="species-body">
        <main className="sp-main">
          {images.length > 0 && <Figure image={images[0]} count={images.length} name={data.name} onOpen={() => setLightbox(0)} />}
          {images.length > 1 && (
            <ul className="sp-thumbs" aria-label="Más láminas">
              {images.slice(1, 9).map((m, i) => (
                <li key={m.url}>
                  <button type="button" onClick={() => setLightbox(i + 1)} aria-label={`Ampliar lámina ${i + 2} de ${images.length}`}>
                    <img src={thumb(m.url, 250)} alt="" loading="lazy" onError={(e) => { e.currentTarget.closest('li').hidden = true }} />
                  </button>
                </li>
              ))}
            </ul>
          )}
          {types.length > 0
            ? types.map((t) => <TextSection key={t} type={t} items={byType[t]} />)
            : <p className="margin-note">No hay textos registrados para esta especie.</p>}
        </main>

        <aside className="taxon-margin" aria-label="Al margen">
          <h2 className="folio-h2">Datos</h2>
          <dl className="margin-stats">
            {iucn && (
              <div><dt>Lista Roja UICN</dt>
                <dd><abbr title={data.conservation_overall || ''} className={`iucn-tag${['VU', 'EN', 'CR', 'EW', 'EX'].includes(iucn) ? ' threat' : ''}`}>{IUCN[iucn]?.label || iucn} ({iucn})</abbr></dd></div>
            )}
            {habitEs(data.habit) && <div><dt>Hábito</dt><dd>{habitEs(data.habit)}</dd></div>}
            <div><dt>Imágenes</dt><dd>{images.length}</dd></div>
            <div><dt>Sonidos</dt><dd>{sounds.length}</dd></div>
            <div><dt>Textos</dt><dd>{data.descriptions.filter((d) => d.type !== 'reference').length}</dd></div>
          </dl>

          {data.genome && <Genome g={data.genome} />}

          {sounds.length > 0 && (
            <>
              <h2 className="folio-h2">Sonidos</h2>
              <ul className="sp-sounds">
                {sounds.slice(0, 3).map((m, i) => (
                  <li key={m.url}><SoundPlayer sound={m} label={`grabación ${i + 1} de ${data.name}`} /></li>
                ))}
              </ul>
              {sounds.length > 3 && rel.parent && (
                <p className="margin-note"><Link to={`/taxon/${rel.parent.rank}/${rel.parent.key}/sounds`}>Más sonidos del género</Link></p>
              )}
            </>
          )}

          <h2 className="folio-h2">Distribución</h2>
          {countries.length > 0 ? (
            <>
              <MarginMap countries={countries} />
              <ul className="sp-countries">{dist.slice(0, COUNTRIES_SHOWN).map(countryItem)}</ul>
              {dist.length > COUNTRIES_SHOWN && (
                <details className="sp-names-other">
                  <summary>Otros {dist.length - COUNTRIES_SHOWN} países</summary>
                  <ul className="sp-countries">{dist.slice(COUNTRIES_SHOWN).map(countryItem)}</ul>
                </details>
              )}
              <p className="margin-note">
                Registros en GBIF por país (incluyen iNaturalist y eBird)
                {dist.some((d) => d.status) && '; nativa o introducida según WCVP (Kew)'}.
              </p>
            </>
          ) : <p className="margin-note">Sin datos de distribución.</p>}

          {data.synonyms?.length > 0 && (
            <>
              <h2 className="folio-h2">Sinónimos</h2>
              <ul className="sp-synonyms">{data.synonyms.slice(0, 10).map((s) => <li key={s} className="binomial">{s}</li>)}</ul>
              {data.synonyms.length > 10 && (
                <details className="sp-names-other sp-syn-more">
                  <summary>Otros {data.synonyms.length - 10}</summary>
                  <ul className="sp-synonyms">{data.synonyms.slice(10).map((s) => <li key={s} className="binomial">{s}</li>)}</ul>
                </details>
              )}
            </>
          )}

        </aside>
      </div>

      {data.interactions?.length > 0 && <Interactions groups={data.interactions} />}

      {rel.parent && <Kinship species={data} rel={rel} card={{
        key: data.key, name: data.name, rank: 'species', conservation: iucn, common_names: namesEs,
        flags: { images: images.length, sounds: sounds.length, countries: countries.length,
          descriptions: data.descriptions.filter((d) => d.type !== 'reference').length },
      }} />}

      {lightbox != null && (
        <ImageLightbox items={images} index={lightbox} onClose={() => setLightbox(null)} speciesName={data.name} />
      )}
    </div>
  )
}
