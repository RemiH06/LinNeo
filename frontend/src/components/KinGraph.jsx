import { useNavigate } from 'react-router'
import { hrefOf } from './TaxonCard'

/*
  Minigrafo de parentesco de una especie: el abuelo (casi siempre la familia) al
  centro, sus hijos (géneros) en un anillo con rótulos radiales y el padre a la
  derecha, y las especies del padre en columna tras él. El tamaño del punto sigue sus especies.
  Es solo la imagen: la lista de fichas de abajo tiene los mismos enlaces, así que
  los nodos no entran al orden de tabulación.
*/
const W = 760, H = 560
const C = { x: 270, y: H / 2 }
const R1 = 125            // anillo de géneros
const GAP = 0.6           // media cuña libre (rad) a la derecha, donde van las especies
const COL = 120           // distancia del padre a la columna de especies
const ROW = 24            // separación vertical de las especies
const MAX_KIN = 15

const polar = (o, r, a) => ({ x: o.x + r * Math.cos(a), y: o.y + r * Math.sin(a) })
const dot = (n) => 3 + Math.min(9, Math.sqrt(n || 1))
const deg = (a) => (a * 180) / Math.PI

export default function KinGraph({ species, rel }) {
  const navigate = useNavigate()
  const { grandparent: gp, parent, parent_siblings: others = [], siblings = [] } = rel
  if (!gp || !parent) return null

  // El padre en el ángulo 0; los demás géneros repartidos fuera de la cuña de la derecha.
  const ring = [{ ...parent, a: 0 }, ...others.map((g, i) => ({
    ...g, a: GAP + ((2 * Math.PI - 2 * GAP) * (i + 0.5)) / others.length,
  }))].map((g) => ({ ...g, ...polar(C, R1, g.a), r: dot(g.flags?.species) }))
  const p = ring[0]

  // Especies del padre en columna, la actual en medio.
  const kin = siblings.slice(0, MAX_KIN - 1)
  kin.splice(Math.floor(kin.length / 2), 0, { key: species.key, name: species.name, rank: 'species', current: true })
  const top = p.y - ((kin.length - 1) * ROW) / 2
  const col = kin.map((s, i) => ({ ...s, x: p.x + COL, y: top + i * ROW }))

  const go = (n) => (e) => { e.preventDefault(); if (!n.current) navigate(hrefOf(n)) }
  // Rótulo radial: sale del punto hacia afuera; en la mitad izquierda se voltea para leerse.
  const radial = (g) => {
    const left = Math.cos(g.a) < 0
    const rot = deg(g.a) + (left ? 180 : 0)
    return (
      <text x={g.x} y={g.y} dx={left ? -(g.r + 5) : g.r + 5} dy="4" textAnchor={left ? 'end' : 'start'}
        transform={`rotate(${rot} ${g.x} ${g.y})`} className="kin-label italic">{g.name}</text>
    )
  }

  return (
    <svg className="kin-graph" viewBox={`0 0 ${W} ${H}`} role="img"
      aria-label={`${species.name} en ${parent.name}, dentro de ${gp.name}, junto a ${others.length} grupos hermanos. La lista de abajo tiene los mismos enlaces.`}>
      {ring.map((g) => <line key={`l${g.key}`} x1={C.x} y1={C.y} x2={g.x} y2={g.y} className={`kin-edge${g === p ? ' on' : ''}`} />)}
      {col.map((s) => (
        <path key={`f${s.key}`} className={`kin-edge${s.current ? ' on' : ''}`} fill="none"
          d={`M${p.x},${p.y} C${p.x + COL / 2},${p.y} ${p.x + COL / 2},${s.y} ${s.x},${s.y}`} />
      ))}

      <a href={hrefOf(gp)} tabIndex={-1} onClick={go(gp)}>
        <title>{gp.name}</title>
        <circle cx={C.x} cy={C.y} r={11} className="kin-node gp" />
        <text x={C.x} y={C.y + 30} textAnchor="middle" className="kin-label gp">{gp.name}</text>
      </a>

      {ring.map((g) => (
        <a key={g.key} href={hrefOf(g)} tabIndex={-1} onClick={go(g)}>
          <title>{`${g.name} · ${(g.flags?.species ?? 0).toLocaleString('es-MX')} especies`}</title>
          <circle cx={g.x} cy={g.y} r={g.r} className={`kin-node${g === p ? ' on' : ''}`} />
          {g === p
            ? <text x={g.x} y={g.y - g.r - 8} textAnchor="middle" className="kin-label italic strong">{g.name}</text>
            : radial(g)}
        </a>
      ))}

      {col.map((s) => (
        <a key={s.key} href={hrefOf(s)} tabIndex={-1} onClick={go(s)}>
          <title>{s.name}</title>
          <circle cx={s.x} cy={s.y} r={s.current ? 6 : 3.5} className={`kin-node sp${s.current ? ' on' : ''}`} />
          <text x={s.x + 10} y={s.y + 4} className={`kin-label italic${s.current ? ' strong' : ''}`}>{s.name}</text>
        </a>
      ))}
    </svg>
  )
}
