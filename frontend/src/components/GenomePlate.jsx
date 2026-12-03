// Genoma (S8, RF-02 y RF-03) como una lámina de citología: las cifras grandes en Caslon a la
// izquierda y el cariograma a la derecha, un bastón por cromosoma a escala del más largo.
// Solo medidas directas (GoaT) y largos del ensamblado de referencia (NCBI). Sin centrómeros
// ni bandas: no tenemos esos datos y no se dibujan inventados.
const ASSEMBLY_ES = { 'Complete Genome': 'genoma completo', Chromosome: 'a nivel de cromosoma', Scaffold: 'en andamios', Contig: 'en contigs' }
const KARYO_MAX = 60
const LABELS_MAX = 30

function size(n) {
  return n >= 1e9
    ? [(n / 1e9).toLocaleString('es-MX', { maximumFractionDigits: 2 }), 'Gb']
    : [(n / 1e6).toLocaleString('es-MX', { maximumFractionDigits: 1 }), 'Mb']
}
const sizeText = (n) => size(n).join(' ')

function Figure({ label, value, unit, note, text = false }) {
  return (
    <div className={text ? 'gn-text' : undefined}>
      <dt>{label}</dt>
      <dd><span className="gn-big">{value}</span>{unit && <span className="gn-unit">{unit}</span>}{note && <span className="gn-note">{note}</span>}</dd>
    </div>
  )
}

function Karyogram({ k, name }) {
  const max = Math.max(...k.lengths)
  const shown = k.names.slice(0, KARYO_MAX)
  const labels = shown.length <= LABELS_MAX
  return (
    <figure className="karyogram">
      <div className={`karyo-bars${labels ? '' : ' no-labels'}`} aria-hidden="true">
        {shown.map((n, i) => (
          <span key={n + i} className="karyo-bar">
            <span className="karyo-rod" style={{ height: `${Math.max(3, (100 * k.lengths[i]) / max)}%` }} />
            {labels && <small>{n}</small>}
          </span>
        ))}
      </div>
      <figcaption>
        Cariotipo de <i>{name}</i>: {k.names.length} cromosomas del ensamblado{' '}
        <a href={`https://www.ncbi.nlm.nih.gov/datasets/genome/${k.accession}/`} target="_blank" rel="noreferrer">{k.accession}</a>;
        el más largo mide {sizeText(max)}
        {k.names.length > KARYO_MAX && `; se dibujan los primeros ${KARYO_MAX}`}.
      </figcaption>
      <details className="sp-names-other">
        <summary>Largo de cada cromosoma</summary>
        <ul>{k.names.map((n, i) => <li key={n + i}>{n} <span>{sizeText(k.lengths[i])}</span></li>)}</ul>
      </details>
    </figure>
  )
}

export default function GenomePlate({ g, name }) {
  const gs = g.genome_size && size(g.genome_size)
  // GoaT junta 2n y n de fuentes distintas: Arabidopsis trae 2n = 10 y n = 6. Si no cuadran
  // (2n = 2n, o uno más por sistemas XO), se muestra solo 2n, que tiene más respaldo.
  const n = g.haploid_number && (!g.chromosome_number
    || Math.abs(g.chromosome_number - 2 * g.haploid_number) <= 1) ? g.haploid_number : null
  const figures = [
    g.chromosome_number && <Figure key="2n" label="Cromosomas" value={g.chromosome_number} unit="2n" />,
    n && <Figure key="n" label="Número haploide" value={n} unit="n" />,
    gs && <Figure key="gs" label="Tamaño del genoma" value={gs[0]} unit={gs[1]} />,
    g.assembly_level && (
      <Figure key="as" text label="Mejor ensamblado" value={ASSEMBLY_ES[g.assembly_level] || g.assembly_level}
        note={g.assembly_span ? `${sizeText(g.assembly_span)} ensamblados` : null} />
    ),
  ].filter(Boolean)
  if (!figures.length && !g.karyotype) return null
  return (
    <section className="genome" aria-labelledby="genoma">
      <h2 id="genoma" className="folio-h2">Genoma</h2>
      <div className={`genome-plate${g.karyotype ? '' : ' no-karyo'}`}>
        {figures.length > 0 && <dl className="genome-figures">{figures}</dl>}
        {g.karyotype && <Karyogram k={g.karyotype} name={name} />}
      </div>
      <p className="margin-note">
        Medidas directas de <a href="https://goat.genomehubs.org/" target="_blank" rel="noreferrer">GoaT</a> (Genomes on a Tree);
        las que GoaT estima a partir de especies cercanas no se muestran
        {g.ncbi && <>. <a href={`https://www.ncbi.nlm.nih.gov/datasets/genome/?taxon=${g.ncbi}`} target="_blank" rel="noreferrer">Todos los ensamblados en NCBI</a></>}.
      </p>
    </section>
  )
}
