import { useEffect, useRef } from 'react'
import { useLocation, useSearchParams } from 'react-router'

/*
  Filtros de las listas (lámina y país) guardados en la URL, para compartirlos y
  que sobrevivan a recargar: ?con=imagen.texto&letra=A&pais=MX&continente=Europe

  Los de `carry` se recuerdan en la pestaña (sessionStorage) y se ponen solos al
  abrir otra lámina que llega sin filtros en su URL. La letra no viaja: depende
  de los hijos de cada lámina.
*/
export const CONTENT = [
  ['images', 'imagen'], ['descriptions', 'texto'], ['sounds', 'sonido'], ['common_names', 'nombre común'],
]
const SLUG = { images: 'imagen', descriptions: 'texto', sounds: 'sonido', common_names: 'nombre' }
const PARAMS = ['con', 'letra', 'pais', 'continente']
const STORE = 'linneo-filtros'

const readStore = () => { try { return JSON.parse(sessionStorage.getItem(STORE)) || {} } catch { return {} } }

export function useFilters(carry = ['con']) {
  const [params, setParams] = useSearchParams()
  const { pathname } = useLocation()
  const lastPath = useRef(null)

  useEffect(() => {
    const entering = lastPath.current !== pathname
    lastPath.current = pathname
    if (entering && !PARAMS.some((p) => params.has(p))) {
      const saved = Object.fromEntries(Object.entries(readStore()).filter(([k]) => carry.includes(k)))
      if (Object.keys(saved).length) { setParams(saved, { replace: true }); return }
    }
    const store = readStore()
    for (const k of carry) { if (params.get(k)) store[k] = params.get(k); else delete store[k] }
    sessionStorage.setItem(STORE, JSON.stringify(store))
  }, [pathname, params])

  const con = (params.get('con') || '').split('.')
  const only = Object.fromEntries(CONTENT.map(([k]) => [k, con.includes(SLUG[k])]))
  const letterParam = params.get('letra')
  const letter = /^[A-Z]$/.test(letterParam || '') ? letterParam : null
  const countryParam = params.get('pais')
  const country = /^[A-Z]{2}$/.test(countryParam || '') ? countryParam : null
  const continent = params.get('continente') || null

  const update = (changes) => setParams((prev) => {
    const next = new URLSearchParams(prev)
    for (const [k, v] of Object.entries(changes)) { if (v) next.set(k, v); else next.delete(k) }
    return next
  }, { replace: true })

  return {
    only, letter, country, continent,
    any: Object.values(only).some(Boolean) || !!letter || !!country || !!continent,
    setOnly: (kind, on) => update({
      con: CONTENT.map(([k]) => k).filter((k) => (k === kind ? on : only[k])).map((k) => SLUG[k]).join('.'),
    }),
    setLetter: (l) => update({ letra: l }),
    setCountry: (c) => update({ pais: c, continente: null }),
    setContinent: (c) => update({ continente: c, pais: null }),
    clear: () => update(Object.fromEntries(PARAMS.map((p) => [p, null]))),
  }
}
