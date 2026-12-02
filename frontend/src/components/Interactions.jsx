import TaxonCard from './TaxonCard'

// Interacciones de una especie (S8, RF-05): grupos por tipo y dirección, como los da la API
// (`out` = la especie es el sujeto). Cada grupo trae a lo más 24, de más a menos registros.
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

export default function Interactions({ groups }) {
  return (
    <section className="interactions" aria-labelledby="interacciones">
      <h2 id="interacciones" className="folio-h2">Interacciones</h2>
      <div className="kin-lists">
        {groups.map((g) => {
          const id = `int-${g.type}-${g.out ? 'out' : 'in'}`
          return (
            <div key={id}>
              <h3 id={id}>{(LABEL[g.type] || [g.type, g.type])[g.out ? 0 : 1]}</h3>
              <ul className="cards" aria-labelledby={id}>
                {g.items.map((x) => <TaxonCard key={x.key} child={x} note={records(x.records)} />)}
              </ul>
              {g.total > g.items.length && (
                <p className="kin-more">Y otros {fmt(g.total - g.items.length)}; aquí van los de más registros.</p>
              )}
            </div>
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
