import { Link } from 'react-router'
import SiteHeader from '../components/SiteHeader'
import '../theme/credits.css'
import { usePageTitle } from '../hooks/usePageTitle'

// Créditos y licencias (RF-10): de dónde sale cada dato, con qué licencia y cómo citarlo.
// Al cambiar una fuente o rehacer la descarga de GBIF, actualizar aquí (DOI y fechas).

const DATA = [
  {
    name: 'GBIF Backbone Taxonomy',
    what: 'El árbol completo: 2.9 millones de taxones, sus sinónimos y nombres comunes, y el estado global de la Lista Roja de la UICN que el backbone trae de sus fuentes.',
    license: 'CC BY 4.0',
    cite: 'GBIF Secretariat (2023). GBIF Backbone Taxonomy. Versión del 28 de agosto de 2023.',
    doi: '10.15468/39omei',
  },
  {
    name: 'Registros de GBIF por especie y país',
    what: 'La distribución de cada especie: registros por país, con su desglose en observaciones, ejemplares de colección, iNaturalist (grado de investigación) y eBird. Sin ausencias, sin problemas geoespaciales, sin ejemplares vivos ni fósiles. Reúne 81,444 conjuntos de datos.',
    license: 'CC BY-NC 4.0 (la más restrictiva de los conjuntos incluidos; LinNeo no tiene fines comerciales)',
    cite: 'GBIF.org (30 de noviembre de 2026). GBIF Occurrence Download.',
    doi: '10.15468/dl.jynyqg',
  },
  {
    name: 'World Checklist of Vascular Plants (WCVP)',
    what: 'Si una planta es nativa o introducida en cada país donde tiene registros.',
    license: 'CC BY 4.0',
    cite: 'Govaerts, R., Nic Lughadha, E., Black, N., Turner, R. y Paton, A. (2021). The World Checklist of Vascular Plants, a continuously updated resource for exploring global plant diversity. Scientific Data 8, 215. Royal Botanic Gardens, Kew; versión del 4 de junio de 2026.',
    doi: '10.1038/s41597-021-00997-6',
  },
  {
    name: 'World Geographical Scheme for Recording Plant Distributions (TDWG)',
    what: 'La tabla que traduce las regiones botánicas de WCVP a países.',
    license: 'Estándar abierto de TDWG',
    cite: 'Brummitt, R. K. (2001). World Geographical Scheme for Recording Plant Distributions, 2.ª ed. Hunt Institute for Botanical Documentation.',
  },
  {
    name: 'Global Biotic Interactions (GloBI)',
    what: 'Las interacciones entre especies: qué come cada una, quién la poliniza, sus parásitos y hospederos. GloBI las reúne de cientos de estudios y colecciones.',
    license: 'CC0',
    cite: 'Poelen, J. H., Simons, J. D. y Mungall, C. J. (2014). Global Biotic Interactions: an open infrastructure to share and analyze species-interaction datasets. Ecological Informatics 24, 148-159. Productos de datos interpretados, versión 0.11 (10 de septiembre de 2026).',
    doi: '10.5281/zenodo.22691479',
  },
  {
    name: 'Genomes on a Tree (GoaT)',
    what: 'Tamaño del genoma, número de cromosomas y ensamblados; solo las medidas directas de cada especie, no las estimadas.',
    license: 'Datos abiertos (de NCBI, ENA y bases de cariotipos citadas por GoaT)',
    cite: 'Challis, R., Kumar, S., Sotero-Caio, C., Brown, M. y Blaxter, M. (2023). Genomes on a Tree (GoaT): A versatile, scalable search engine for genomic and sequencing project metadata across the eukaryotic tree of life. Wellcome Open Research 8, 24.',
    doi: '10.12688/wellcomeopenres.18658.1',
  },
  {
    name: 'Plants of the World Online (POWO)',
    what: 'El hábito de crecimiento de las plantas (árbol, hierba, trepadora…).',
    license: 'Términos de uso de Kew',
    cite: 'POWO (2026). Plants of the World Online. Royal Botanic Gardens, Kew.',
    url: 'https://powo.science.kew.org/',
  },
  {
    name: 'Wikipedia',
    what: 'Los resúmenes en español e inglés de cada ficha; cada texto enlaza a su artículo. De los resúmenes en inglés salen también unas 8,300 interacciones que leyó un modelo de lenguaje local; cada una muestra la frase de origen.',
    license: 'CC BY-SA 4.0',
    url: 'https://www.wikipedia.org/',
  },
  {
    name: 'Wikidata',
    what: 'El puente entre GBIF y Wikipedia, el que lleva a NCBI para la genómica y muchos nombres comunes.',
    license: 'CC0',
    url: 'https://www.wikidata.org/',
  },
  {
    name: 'Wikimedia Commons',
    what: 'Las láminas (fotografías e ilustraciones). Cada imagen conserva su autor y su licencia en Commons.',
    license: 'La de cada archivo (CC BY, CC BY-SA, CC0 o dominio público)',
    url: 'https://commons.wikimedia.org/',
  },
  {
    name: 'Imágenes y textos de GBIF',
    what: 'Imágenes, descripciones, referencias y ejemplares tipo publicados con el backbone; muchas imágenes vienen de Plazi y Zenodo.',
    license: 'La de cada conjunto de datos de origen',
  },
  {
    name: 'xeno-canto',
    what: 'Las grabaciones de aves, insectos, murciélagos, ranas y mamíferos. Cada grabación dice quién la hizo y su licencia en el reproductor.',
    license: 'La de cada grabación (CC BY, CC BY-SA, CC BY-NC…)',
    url: 'https://xeno-canto.org/',
  },
  {
    name: 'FishBase',
    what: 'Textos de hábitat de peces.',
    license: 'CC BY-NC 4.0',
    cite: 'Froese, R. y Pauly, D. (eds.) (2026). FishBase. www.fishbase.org.',
  },
  {
    name: 'Natural Earth',
    what: 'Los contornos de los países en todos los mapas (escala 1:50 millones, proyección Equal Earth).',
    license: 'Dominio público',
    url: 'https://www.naturalearthdata.com/',
  },
]

const DESIGN = [
  ['Ernst Haeckel, Kunstformen der Natur (1904)', 'Las siluetas de cada reino al margen, tomadas de los escaneos de Wikimedia Commons. Dominio público.'],
  ['Libre Caslon Display y Libre Caslon Text', 'Pablo Impallari y Rodrigo Fuenzalida. SIL Open Font License 1.1.'],
  ['Fira Code', 'Nikita Prokopov y Mozilla. SIL Open Font License 1.1.'],
  ['Texturas de papel y cianotipo', 'Hechas para LinNeo con Proun, sin imágenes de terceros.'],
]

const SOFTWARE = [
  ['Neo4j Community', 'GPL v3'], ['FastAPI', 'MIT'], ['DuckDB', 'MIT'], ['React y React Router', 'MIT'],
  ['Vite', 'MIT'], ['Three.js', 'MIT'], ['d3-force y d3-force-3d', 'ISC y MIT'], ['Caddy', 'Apache 2.0'],
]

export default function Credits() {
  usePageTitle('Créditos y licencias')
  return (
    <div className="folio credits">
      <SiteHeader />
      <header className="taxon-head">
        <p className="taxon-rank">Colofón</p>
        <h1>Créditos y licencias</h1>
        <p className="taxon-summary">
          LinNeo junta datos abiertos de muchas instituciones y personas. Esta es la lista de cada
          fuente, qué aporta, con qué licencia se usa y cómo citarla. Si reutilizas algo, cita la
          fuente original, no a LinNeo.
        </p>
      </header>

      <section aria-labelledby="datos">
        <h2 id="datos" className="folio-h2">Datos</h2>
        <ul className="credit-list">
          {DATA.map((d) => (
            <li key={d.name}>
              <h3>{d.name}</h3>
              <p>{d.what}</p>
              <p className="credit-meta">
                <span>Licencia: {d.license}</span>
                {d.doi && <span> · DOI <a href={`https://doi.org/${d.doi}`}>{d.doi}</a></span>}
                {d.url && <span> · <a href={d.url}>{d.url.replace(/^https:\/\/|\/$/g, '')}</a></span>}
              </p>
              {d.cite && <p className="credit-cite">{d.cite}</p>}
            </li>
          ))}
        </ul>
      </section>

      <section aria-labelledby="diseno">
        <h2 id="diseno" className="folio-h2">Imágenes y tipografía del sitio</h2>
        <dl className="credit-pairs">
          {DESIGN.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}
        </dl>
      </section>

      <section aria-labelledby="privacidad">
        <h2 id="privacidad" className="folio-h2">Privacidad</h2>
        <div className="credit-prose">
          <p>LinNeo no tiene cuentas, formularios, anuncios ni cookies. Tu navegador guarda tres
            preferencias que no salen de él: el modo día o noche, el grafo en 2D o 3D y los filtros
            de la pestaña abierta.</p>
          <p>El servidor no lleva registro de visitas. Para el límite de consultas recuerda tu dirección
            IP solo en memoria y la olvida uno o dos minutos después de tu última consulta.</p>
          <p>El sitio pasa por Cloudflare, que procesa cada petición según su propia política. Las imágenes
            se cargan directo de Wikimedia Commons y de las otras fuentes, que ven tu dirección IP como en
            cualquier sitio que las muestre; las grabaciones de xeno-canto pasan por LinNeo.</p>
          <p>Los datos se pueden reutilizar bajo la licencia de cada fuente, listada arriba.</p>
        </div>
      </section>

      <section aria-labelledby="software">
        <h2 id="software" className="folio-h2">Software</h2>
        <dl className="credit-pairs compact">
          {SOFTWARE.map(([k, v]) => <div key={k}><dt>{k}</dt><dd>{v}</dd></div>)}
        </dl>
        <p className="credit-meta">
          El código de LinNeo es abierto, con licencia AGPL v3: <a href="https://github.com/RemiH06/LinNeo">github.com/RemiH06/LinNeo</a>.
          Hecho por RemLam. <Link to="/">Volver al árbol de la vida</Link>.
        </p>
      </section>
    </div>
  )
}
