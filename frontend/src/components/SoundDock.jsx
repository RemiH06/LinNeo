import { Link } from 'react-router'
import { thumb, webUrl } from '../api/media'
import SoundPlayer from './SoundPlayer'

/*
  Atril de grabaciones: un reproductor independiente por especie (pueden sonar
  varias a la vez), fijo abajo, con el reproductor compartido (SoundPlayer).
  Props: tabs [{ id, name, commonName, image, sound, speciesKey }], onClose(id).
*/

export default function SoundDock({ tabs, onClose }) {
  if (!tabs.length) return null
  return (
    <section className="dock" aria-label="Atril de grabaciones">
      <ul>{tabs.map((t) => <Recording key={t.id} tab={t} onClose={() => onClose(t.id)} />)}</ul>
    </section>
  )
}

function Recording({ tab, onClose }) {
  return (
    <li className="rec">
      <span className="rec-plate">{tab.image && <img src={thumb(tab.image, 120)} alt="" />}</span>
      <div className="rec-body">
        <p className="rec-title">
          <Link className="binomial" to={`/species/${tab.speciesKey}`}>{tab.name}</Link>
          {tab.commonName && <span className="entry-note">{tab.commonName}</span>}
        </p>
        <SoundPlayer sound={tab.sound} label={`la grabación de ${tab.name}`} autoPlay />
      </div>
      <div className="rec-actions">
        <a className="ctl" href={webUrl(tab.sound.url) ?? undefined} target="_blank" rel="noreferrer" download>Descargar</a>
        <button type="button" className="ctl" onClick={onClose}>Cerrar</button>
      </div>
    </li>
  )
}
