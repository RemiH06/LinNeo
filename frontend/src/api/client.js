const API_BASE = import.meta.env.VITE_API_BASE || '/api'
async function get(path) {
  const res = await fetch(`${API_BASE}${path}`)
  if (!res.ok) {
    const detail = await res.json().catch(() => ({}))
    throw new Error(detail.detail || `Error ${res.status}`)
  }
  return res.json()
}
export const api = {
  stats: () => get('/stats'),
  // API v2: los taxones se piden solo por taxonID; `rank` queda en las rutas del front.
  search: (q, limit = 25, offset = 0) => get(`/search?q=${encodeURIComponent(q)}&limit=${limit}&offset=${offset}`),
  searchClades: (q, limitPerGroup = 100, mode = 'contains') => get(`/search/clades?q=${encodeURIComponent(q)}&limit_per_group=${limitPerGroup}&mode=${mode}`),
  searchCladesByRank: (rank, q, limitPerGroup = 100, mode = 'contains') => get(`/search/clades/${rank}?q=${encodeURIComponent(q)}&limit_per_group=${limitPerGroup}&mode=${mode}`),
  species: (key) => get(`/species/${key}`),
  taxon: (key, offset = 0) => get(`/taxon/${key}${offset ? `?offset=${offset}` : ''}`),
  taxonGallery: (key, limit = 250, offset = 0) => get(`/taxon/${key}/gallery?limit=${limit}&offset=${offset}`),
  taxonSounds: (key, limit = 250) => get(`/taxon/${key}/sounds?limit=${limit}`),
  taxonInfographic: (key) => get(`/taxon/${key}/infographic`),
  filter: (params) => {
    const qs = new URLSearchParams(
      Object.entries(params).filter(([, v]) => v != null && v !== '')
    ).toString()
    return get(`/filter?${qs}`)
  },
  // shui
  kingdoms: () => get('/kingdoms'),
  graph: () => get('/graph'),
  graphFocus: (key) => get(`/graph/${key}`),
  randomPool: (kingdoms = [], n = 8) => {
    const qs = new URLSearchParams()
    kingdoms.forEach((k) => qs.append('kingdoms', k))
    qs.set('n', n)
    return get(`/random/pool?${qs.toString()}`)
  },
  randomDescendants: (key, n = 9) => get(`/random/${key}?n=${n}`),
  today: () => get('/today'),
  // Preguntas libres (S8): privada, detrás de Cloudflare Access.
  ask: async (question) => {
    const res = await fetch(`${API_BASE}/ask`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ question }),
    })
    if (!res.ok) {
      const detail = await res.json().catch(() => ({}))
      const err = new Error(detail.detail || `Error ${res.status}`)
      err.status = res.status
      err.retryAfter = Number(res.headers.get('Retry-After')) || null
      throw err
    }
    return res.json()
  },
  mapCountry: (code, { offset = 0, kingdom } = {}) => {
    const qs = new URLSearchParams({ offset })
    if (kingdom) qs.set('kingdom', kingdom)
    return get(`/map/country/${encodeURIComponent(code)}?${qs}`)
  },
}
// Estados IUCN: codigo -> {label, color}
export const IUCN = {
  LC: { label: 'Preocupación menor', color: '#00F090' },
  NT: { label: 'Casi amenazada', color: '#9ACD32' },
  VU: { label: 'Vulnerable', color: '#F0C000' },
  EN: { label: 'En peligro', color: '#F08000' },
  CR: { label: 'En peligro crítico', color: '#F04050' },
  RE: { label: 'Extinta regionalmente', color: '#A04060' },
  EW: { label: 'Extinta en estado silvestre', color: '#8060FF' },
  EX: { label: 'Extinta', color: '#606060' },
  DD: { label: 'Datos insuficientes', color: '#7090C0' },
  NE: { label: 'No evaluada', color: '#5A6080' },
}