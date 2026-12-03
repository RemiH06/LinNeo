// Signos de las interacciones (S8, propuesta A elegida por Remi): una notación propia, como los
// signos de Linneo para anual o perenne. El punto lleno es la especie de la ficha y el círculo
// hueco, la otra; el trazo entre ellos dice la relación. En un renglón de entrada ("lo comen")
// se invierten: el otro organismo es quien actúa (hueco) y la especie de la ficha, quien recibe
// (llena). Decorativos: el nombre de la relación siempre va escrito al lado.
const C = (x, y, r) => `M${x - r},${y}a${r},${r} 0 1,0 ${2 * r},0a${r},${r} 0 1,0 ${-2 * r},0`

// actor: quien hace la relación; target: a quien se le hace; rel: el trazo; dots: puntos
// sueltos (polen, semillas, el organismo que lleva el vector) que siempre van llenos.
const ACTOR = C(7, 20, 3.2)
const TARGET = C(31, 20, 5)
const ARROW = 'M11.5,20 H24 M20.5,16.5 L24.5,20 L20.5,23.5'
const FLOWER = ' M31,13.5 V10.5 M36.5,17 L39,16 M36.5,23 L39,24 M31,26.5 V29.5 M25.5,17 L23,16'

const SIGNS = {
  eats: { actor: ACTOR, target: TARGET, rel: ARROW },
  pollinates: { actor: ACTOR, target: TARGET, rel: FLOWER,
    dots: C(13, 20, 0.9) + C(16.5, 20, 0.9) + C(20, 20, 0.9) + C(23.5, 20, 0.9) },
  visitsFlowersOf: { actor: ACTOR, target: TARGET, rel: FLOWER + ' M10,16 Q12,11.5 15,10.5 M18,10 Q21,10 23,11.5' },
  dispersesSeedsOf: { actor: ACTOR, target: TARGET,
    rel: 'M11.5,20 H24 M35,15.5 L36.8,12.5 M36.2,20 H37.6 M35,24.5 L36.8,27.5', dots: C(38, 11, 1) + C(39, 20, 1) + C(38, 29, 1) },
  // El parásito, aferrado al borde de su hospedero.
  parasiteOf: { actor: C(26.6, 15.6, 2.5), target: TARGET, rel: 'M24.4,14.4 L22.4,13 M24.3,16.8 L21.7,17 M25.9,13.3 L25,11' },
  // El patógeno, con espículas, dentro.
  pathogenOf: { actor: C(31, 20, 1.8), target: TARGET, rel: 'M31,16.6 V15.4 M31,23.4 V24.6 M27.6,20 H26.4 M34.4,20 H35.6' },
  // El vector lleva algo (el anillo con su punto) hasta el otro.
  vectorOf: { actor: ACTOR, target: TARGET, rel: ARROW + ' ' + C(18, 20, 2.8), dots: C(18, 20, 1.3) },
  hasHost: { actor: C(31, 12.4, 2.6), target: TARGET, rel: '' },
  mycorrhizaOf: { actor: ACTOR, target: TARGET, rel: 'M10.5,18 Q18,13 26.3,18.5 M10.5,20 Q18,21.5 26,20 M10.5,22 Q18,27 26.3,21.5' },
  epiphyteOf: { actor: C(31, 7.6, 2.4), target: TARGET, rel: 'M31,15 V10' },
  mutualistOf: { actor: ACTOR, target: TARGET, rel: 'M11.5,17.5 H24.5 M22,15 L24.5,17.5 M24.5,22.5 H11.5 M14,25 L11.5,22.5' },
  symbiontOf: { actor: C(31, 20, 2.2), target: TARGET, rel: '' },
}

export default function InteractionIcon({ type, out = true }) {
  const s = SIGNS[type]
  if (!s) return null
  // De salida, el actor (la especie) va lleno y el otro hueco. De entrada, el disco lleno es la
  // especie y el actor se dibuja hueco con fondo de papel encima: si no, un parásito en el borde
  // o un patógeno dentro quedarían tapados por el disco.
  return (
    <svg className="int-icon" viewBox="0 0 40 40" width="44" height="44" aria-hidden="true" focusable="false">
      {out ? (
        <>
          <path className="int-fill" d={`${s.actor} ${s.dots || ''}`} />
          <path className="int-line" d={`${s.target} ${s.rel}`} />
        </>
      ) : (
        <>
          <path className="int-fill" d={`${s.target} ${s.dots || ''}`} />
          <path className="int-line" d={s.rel} />
          <path className="int-cut" d={s.actor} />
        </>
      )}
    </svg>
  )
}
