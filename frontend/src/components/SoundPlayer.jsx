import { useEffect, useRef, useState } from 'react'
import { licenseName, sourceName, webUrl } from '../api/media'

/*
  Reproductor de una grabación, el mismo en la ficha y en el atril de sonidos.
  Si la grabación trae sonograma (xeno-canto lo publica en PNG), la barra de
  posición va encima de él con una aguja; si no, es una barra simple.
  Todo es nativo (botones y deslizadores), así que funciona con teclado, lector
  y dedo; además, con el foco dentro: espacio o k reproduce o pausa, j y l
  saltan 5 s. Crédito y licencia siempre a la vista (CC BY lo pide).

  xeno-canto no acepta rangos y sin ellos Chrome no puede saltar: sus grabaciones
  se bajan enteras al primer play por /xc/ (mismo origen, Caddy) y suenan como
  blob. Si eso falla, la URL directa: suena, pero no salta.

  sound: { url, creator, title, license, source, source_url, preview, duration }
*/
const XC = /^https:\/\/xeno-canto\.org\/(\d+)\/download$/
export const clock = (s) => (Number.isFinite(s) ? `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, '0')}` : '–:––')
const fromClock = (txt) => {
  const m = txt?.match(/^(\d+):(\d{2})$/)
  return m ? Number(m[1]) * 60 + Number(m[2]) : NaN
}
const TYPE_ES = { song: 'canto', call: 'llamada', 'flight call': 'llamada en vuelo', 'alarm call': 'alarma', drumming: 'tamborileo', echolocation: 'ecolocalización' }
const typeEs = (t) => t?.split(',').map((x) => TYPE_ES[x.trim().toLowerCase()] || x.trim()).filter(Boolean).join(', ')

export default function SoundPlayer({ sound, label, autoPlay = false }) {
  const audio = useRef(null)
  const [playing, setPlaying] = useState(false)
  const [time, setTime] = useState(0)
  const [duration, setDuration] = useState(() => fromClock(sound.duration))
  const [volume, setVolume] = useState(1)
  const [failed, setFailed] = useState(false)
  const [sono, setSono] = useState(!!webUrl(sound.preview))
  const xc = sound.url?.match(XC)
  const [src, setSrc] = useState(xc ? null : sound.url)
  const [busy, setBusy] = useState(false)
  const pending = useRef(null)      // { play, time } para cuando llegue el archivo
  const loading = useRef(null)

  const load = () => {
    if (!loading.current) {
      setBusy(true)
      loading.current = fetch(`/xc/${xc[1]}/download`)
        .then((r) => (r.ok ? r.blob() : Promise.reject(new Error(r.status))))
        .then((b) => URL.createObjectURL(b))
        .catch(() => sound.url)
        .then((url) => { setSrc(url); setBusy(false) })
    }
  }
  useEffect(() => () => { if (src?.startsWith('blob:')) URL.revokeObjectURL(src) }, [src])
  useEffect(() => {   // llegó el archivo: aplicar lo que se pidió mientras bajaba
    const p = pending.current
    if (!src || !p) return
    pending.current = null
    if (p.time != null) audio.current.currentTime = p.time
    if (p.play) audio.current.play().catch(() => setPlaying(false))
  }, [src])
  useEffect(() => { if (autoPlay) toggle() }, [])   // el atril abre sonando

  function toggle() {
    if (!src) { pending.current = { ...pending.current, play: true }; load(); return }
    if (audio.current.paused) audio.current.play().catch(() => {})
    else audio.current.pause()
  }
  const seek = (t) => {
    const to = Math.max(0, Math.min(t, Number.isFinite(duration) ? duration : t))
    if (!src) { pending.current = { ...pending.current, time: to }; setTime(to); load(); return }
    audio.current.currentTime = to
  }
  const onKey = (e) => {
    if (e.ctrlKey || e.metaKey || e.altKey) return
    const onButton = e.target.tagName === 'BUTTON' || e.target.tagName === 'A'
    if ((e.key === ' ' && !onButton) || e.key === 'k') { e.preventDefault(); e.stopPropagation(); toggle() }
    else if (e.key === 'j') { e.preventDefault(); e.stopPropagation(); seek(audio.current.currentTime - 5) }
    else if (e.key === 'l') { e.preventDefault(); e.stopPropagation(); seek(audio.current.currentTime + 5) }
  }

  const max = Number.isFinite(duration) ? duration : 0
  const pct = max ? (100 * time) / max : 0
  const lic = licenseName(sound.license)
  const kind = typeEs(sound.title)
  const origin = webUrl(sound.source_url)

  return (
    <div className="player" role="group" aria-label={`Reproductor: ${label}`} onKeyDown={onKey}>
      <audio ref={audio} src={src || undefined} preload="metadata"
        onPlay={() => setPlaying(true)} onPause={() => setPlaying(false)} onEnded={() => setPlaying(false)}
        onTimeUpdate={(e) => setTime(e.currentTarget.currentTime)}
        onLoadedMetadata={(e) => Number.isFinite(e.currentTarget.duration) && setDuration(e.currentTarget.duration)}
        onDurationChange={(e) => Number.isFinite(e.currentTarget.duration) && setDuration(e.currentTarget.duration)}
        onError={() => setFailed(true)} />
      {failed ? <p className="margin-note">No se pudo cargar la grabación.</p> : (
        <>
          <div className={`player-track${sono ? ' has-sono' : ''}`} style={{ '--pos': `${pct}%` }}>
            {sono && <img src={sound.preview} alt="" loading="lazy" onError={() => setSono(false)} />}
            <input type="range" min="0" max={max} step="0.1" value={Math.min(time, max)}
              aria-label={`Posición en ${label}`} aria-valuetext={`${clock(time)} de ${clock(duration)}`}
              onChange={(e) => seek(Number(e.target.value))} />
          </div>
          <div className="player-controls">
            <button type="button" className="ctl player-toggle" onClick={toggle} aria-pressed={playing} aria-busy={busy}>{busy ? 'Cargando…' : playing ? 'Pausar' : 'Reproducir'}</button>
            <button type="button" className="ctl" onClick={() => seek(time - 5)} aria-label="Atrás 5 segundos">−5 s</button>
            <button type="button" className="ctl" onClick={() => seek(time + 5)} aria-label="Adelante 5 segundos">+5 s</button>
            <span className="player-time">{clock(time)} / {clock(duration)}</span>
            <label className="player-vol">
              <span className="sr-only">Volumen de {label}</span>
              <input type="range" min="0" max="1" step="0.05" value={volume}
                aria-valuetext={`${Math.round(volume * 100)} %`}
                onChange={(e) => { const v = Number(e.target.value); setVolume(v); audio.current.volume = v }} />
            </label>
          </div>
        </>
      )}
      <p className="player-credit">
        {kind && <span>{kind} · </span>}
        {sound.creator ? <span>Grabó {sound.creator}</span> : <span>Autor en la fuente</span>}
        {' · '}{origin ? <a href={origin} target="_blank" rel="noreferrer">{sourceName(sound.source) || 'fuente'}</a> : sourceName(sound.source)}
        {lic && <> · {webUrl(sound.license) ? <a href={sound.license} target="_blank" rel="noreferrer license">{lic}</a> : lic}</>}
      </p>
    </div>
  )
}
