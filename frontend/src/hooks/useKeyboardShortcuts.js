import { useEffect, useRef } from 'react'

/*
  Atajos de teclado. Sin Ctrl: los Ctrl+letra son del navegador (buscar, recargar,
  historial). Los globales los atiende <Shortcuts /> en App; cada vista registra
  aquí los suyos y lo que Esc debe cerrar.

  Esc cierra lo último que se abrió: una pila, porque el visor puede abrirse sobre
  una lámina que ya tiene su propio "salir" (el nivel anterior del mapa).
*/
const escStack = []
let pageKeys = null

/** fn se llama con Esc mientras `enabled`; gana el registro más reciente. */
export function useEscape(fn, enabled = true) {
  const ref = useRef(fn)
  ref.current = fn
  useEffect(() => {
    if (!enabled) return
    const entry = () => ref.current()
    escStack.push(entry)
    return () => {
      const i = escStack.lastIndexOf(entry)
      if (i >= 0) escStack.splice(i, 1)
    }
  }, [enabled])
}

/** Teclas propias de la vista: [{ key: 'r', label: 'Reiniciar el grafo', run }]. */
export function usePageKeys(keys) {
  const ref = useRef(keys)
  ref.current = keys
  useEffect(() => {
    pageKeys = ref
    return () => { if (pageKeys === ref) pageKeys = null }
  }, [])
}

export const currentPageKeys = () => pageKeys?.current || []

export function runEscape() {
  const top = escStack[escStack.length - 1]
  if (!top) return false
  top()
  return true
}

// Un checkbox o un botón con foco no escriben: ahí los atajos sí valen.
export const isTyping = (el) =>
  !!el?.matches?.('input:not([type=checkbox], [type=radio], [type=button], [type=submit], [type=range]), textarea, select, [contenteditable=""], [contenteditable=true]')

/** 1–9 abren el hijo N de la lista visible (lámina y país). */
export function useOpenNth(items, open, what = 'el elemento') {
  usePageKeys(Array.from({ length: Math.min(9, items?.length || 0) }, (_, i) => ({
    key: String(i + 1), label: i === 0 ? `Abrir ${what} 1 a 9 de la lista` : null, run: () => open(items[i]),
  })))
}
