// Viñetas de las interacciones (S8): trazos finos como de grabado, en la tinta del reino
// (currentColor). Decorativas: el nombre de la relación siempre va escrito al lado.
const C = (cx, cy, r) => `M${cx - r},${cy}a${r},${r} 0 1,0 ${2 * r},0a${r},${r} 0 1,0 ${-2 * r},0`

const PATHS = {
  // Espina de pez: comer.
  eats: ['M5,16 H23', 'M23,16 l5,-4 v8 z', 'M9,12 l2,4 l-2,4', 'M13,11 l2,5 l-2,5', 'M17,10 l2,6 l-2,6',
    C(6, 16, 1.2)],
  // Flor con granos de polen que salen: polinizar.
  pollinates: [C(12, 18, 2.5), 'M12,15.5 q-3,-6 0,-8 q3,2 0,8', 'M14.5,18 q6,-3 8,0 q-2,3 -8,0',
    'M12,20.5 q3,6 0,8 q-3,-2 0,-8', 'M9.5,18 q-6,3 -8,0 q2,-3 8,0', C(22, 8, .9), C(26, 5, .9), C(25, 11, .9)],
  // Flor y una ruta de vuelo punteada: visitar flores.
  visitsFlowersOf: [C(10, 21, 2.5), 'M10,18.5 q-3,-5 0,-7 q3,2 0,7', 'M12.5,21 q5,-3 7,0 q-2,3 -7,0',
    'M10,23.5 q3,5 0,7', 'M7.5,21 q-5,3 -6,0', 'M14,12 q4,-7 10,-6', C(25.5, 5.5, 1.5)],
  // Sámara (semilla alada): dispersar semillas.
  dispersesSeedsOf: [C(9, 23, 3), 'M11,21 Q16,6 28,4 Q24,14 12,23', 'M14,18 Q19,11 25,7'],
  // Garrapata: parásito.
  parasiteOf: ['M16,9 a6,8 0 1,0 0.01,0', C(16, 7, 2.2), 'M11,13 l-5,-3', 'M10.5,17 l-6,0', 'M11,21 l-5,3',
    'M12,24 l-3,5', 'M21,13 l5,-3', 'M21.5,17 l6,0', 'M21,21 l5,3', 'M20,24 l3,5'],
  // Virión con espículas: patógeno.
  pathogenOf: [C(16, 16, 6), 'M16,10 V5', 'M16,22 V27', 'M10,16 H5', 'M22,16 H27', 'M11.8,11.8 l-3.5,-3.5',
    'M20.2,20.2 l3.5,3.5', 'M20.2,11.8 l3.5,-3.5', 'M11.8,20.2 l-3.5,3.5', C(16, 4, 1), C(16, 28, 1), C(4, 16, 1), C(28, 16, 1)],
  // Mosquito: vector.
  vectorOf: ['M8,22 L22,10', 'M22,10 l5,-4', 'M14,17 q-8,-10 -2,-12 q4,4 2,12', 'M15,16 q10,-4 11,2 q-5,2 -11,-2',
    'M12,19 l-4,7', 'M16,15 l2,10', 'M19,12 l7,8'],
  // Hoja con un ácaro encima: vivir sobre o dentro de otro.
  hasHost: ['M4,26 Q6,8 26,5 Q26,24 4,26 z', 'M4,26 L22,9', C(17, 17, 2.2), 'M15,15 l-2,-2', 'M19,15 l2,-2',
    'M15,19 l-2,2', 'M19,19 l2,2'],
  // Seta con hifas que bajan a la raíz: micorriza.
  mycorrhizaOf: ['M6,13 Q16,0 26,13 z', 'M14,13 V22', 'M18,13 V22', 'M14,22 q-4,2 -8,6', 'M16,22 v7',
    'M18,22 q4,2 8,6', 'M11,25 q-3,0 -5,-1', 'M21,25 q3,0 5,-1'],
  // Rama con una planta que crece encima: epífita.
  epiphyteOf: ['M3,24 Q16,20 29,23', 'M3,27 Q16,23 29,26', 'M16,21 V12', 'M16,15 q-6,-1 -8,-6 q6,0 8,6',
    'M16,13 q5,-2 8,-7 q-6,0 -8,7'],
  // Dos anillos enlazados: mutualismo.
  mutualistOf: [C(12, 16, 6.5), C(20, 16, 6.5)],
  // Dos formas, una dentro de la otra: simbionte.
  symbiontOf: [C(16, 16, 10), 'M12,16 a4,5 0 1,0 8,0 a4,5 0 1,0 -8,0', C(16, 16, 1.2)],
}

export default function InteractionIcon({ type }) {
  const paths = PATHS[type]
  if (!paths) return null
  return (
    <svg className="int-icon" viewBox="0 0 32 32" width="32" height="32" aria-hidden="true" focusable="false">
      {paths.map((d, i) => <path key={i} d={d} />)}
    </svg>
  )
}
