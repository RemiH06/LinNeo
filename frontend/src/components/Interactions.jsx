import TaxonCard from './TaxonCard'
import InteractionIcon from './InteractionIcon'

// Interacciones de una especie (S8, RF-05) como una tabla del folio: un renglón por tipo y
// dirección (`out` = la especie es el sujeto) con su viñeta grabada; cada renglón se despliega
// en fichas, a lo más 24, de más a menos registros. `<details>` nativo: teclado y lector sin JS.
const LABEL = {
  eats: ['Se alimenta de', 'Se alimentan de ella'],
  pollinates: ['Poliniza a', 'La polinizan'],
  visitsFlowersOf: ['Visita las flores de', 'Visitan sus flores'],
  dispersesSeedsOf: ['Dispersa las semillas de', 'Dispersan sus semillas'],
  parasiteOf: ['Parásito de', 'Sus parásitos'],
  pathogenOf: ['Patógeno de', 'Sus patógenos'],
  vectorOf: ['Vector de', 'Sus vectores'],
  hasHost: ['Vive sobre o dentro de', 'Viven sobre o dentro de ella'],
  mycorrhizaOf: ['Forma micorrizas con', 'Hongos que forman micorrizas con ella'],
  epiphyteOf: ['Crece sobre', 'Crecen sobre ella'],
  mutualistOf: ['Mutualista de', 'Sus mutualistas'],
  symbiontOf: ['Simbionte de', 'Sus simbiontes'],
}
const fmt = (n) => (n ?? 0).toLocaleString('es-MX')
const records = (n) => `${fmt(n)} ${n === 1 ? 'registro' : 'registros'}`

// En pantallas angostas todos empiezan cerrados: abierto, el primero (24 fichas en una columna)
// tapaba la lista de relaciones. En escritorio el primero viene abierto.
const wide = () => typeof window !== 'undefined' && window.matchMedia('(min-width: 720px)').matches

export default function Interactions({ groups }) {
  const openFirst = wide()
  return (
    <section className="interactions" aria-labelledby="interacciones">
      <h2 id="interacciones" className="folio-h2">Interacciones</h2>
      <div className="int-table">
        {groups.map((g, i) => {
          const id = `int-${g.type}-${g.out ? 'out' : 'in'}`
          return (
            <details key={id} className="int-group" open={i === 0 && openFirst}>
              <summary>
                <InteractionIcon type={g.type} />
                <span className="int-label" id={id}>{(LABEL[g.type] || [g.type, g.type])[g.out ? 0 : 1]}</span>
                <span className="int-count">{fmt(g.total)}</span>
              </summary>
              <ul className="cards" aria-labelledby={id}>
                {g.items.map((x) => <TaxonCard key={x.key} child={x} note={records(x.records)} />)}
              </ul>
              {g.total > g.items.length && (
                <p className="kin-more">Y otros {fmt(g.total - g.items.length)}; aquí van los de más registros.</p>
              )}
            </details>
          )
        })}
      </div>
      <p className="margin-note">
        Registros de <a href="https://www.globalbioticinteractions.org/" target="_blank" rel="noreferrer">GloBI</a> (Global
        Biotic Interactions), que reúne estudios, colecciones y observaciones. Un registro es una observación o cita, no una
        medida de qué tan común es la interacción.
      </p>
    </section>
  )
}
