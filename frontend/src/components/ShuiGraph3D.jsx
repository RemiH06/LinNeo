import { useEffect, useRef } from 'react'
import {
  WebGLRenderer, Scene, PerspectiveCamera, Fog, Color, Vector3, Matrix4, Quaternion,
  SphereGeometry, MeshBasicMaterial, InstancedMesh, BufferGeometry, BufferAttribute,
  LineSegments, LineBasicMaterial,
} from 'three'
import { OrbitControls } from 'three/addons/controls/OrbitControls.js'
import { CSS2DRenderer, CSS2DObject } from 'three/addons/renderers/CSS2DRenderer.js'
import { forceSimulation, forceManyBody, forceCollide, forceLink } from 'd3-force-3d'
import { kingdomInk } from '../theme/kingdomColor'

/*
  El grafo de inicio en 3D (RF-08), alternable con ShuiGraph y con sus mismas props.
  Se carga aparte (React.lazy): Three.js no entra al JS inicial.
  - Centro en el origen, primer nivel en una esfera, segundo nivel en un casquete
    alrededor de su padre; luego fuerzas en 3D (d3-force-3d) para que no se encimen.
  - Puntos planos en la tinta de su reino (lámina impresa, sin luces); la niebla
    hacia el papel da la profundidad. Rótulos HTML solo en el centro, el primer
    nivel (si son ≤ 60) y el que está bajo el puntero.
  - Arrastrar gira, la rueda y el pellizco acercan, clic (sin arrastre) centra o abre.
  - El bucle solo corre con el grafo en pantalla y la pestaña visible.
  - onFail(): sin WebGL o con el contexto perdido, la página vuelve al 2D.
*/
const LEVEL1_LABELS = 60
const R1 = 100, R2 = 185          // radios de los niveles en unidades de mundo
const DOT = [5, 3.4, 2.1]          // radio del punto por nivel
const GOLDEN = Math.PI * (3 - Math.sqrt(5))
const PICK_PX = 12                 // tolerancia del clic en px

// Color de un token CSS ya resuelto (los de noche son color-mix): se pinta en un canvas.
// Una sonda nueva por color: con movimiento reducido todo lleva una transición de .01 ms
// y, al cambiarle el color a la misma sonda, getComputedStyle daría el valor anterior.
function cssColors(names) {
  const cv = document.createElement('canvas'); cv.width = cv.height = 1
  const ctx = cv.getContext('2d', { willReadFrequently: true })
  const out = {}
  for (const n of names) {
    const probe = document.createElement('span'); probe.style.color = `var(${n})`
    document.body.appendChild(probe)
    ctx.clearRect(0, 0, 1, 1); ctx.fillStyle = getComputedStyle(probe).color; ctx.fillRect(0, 0, 1, 1)
    probe.remove()
    const [r, g, b] = ctx.getImageData(0, 0, 1, 1).data
    out[n] = new Color().setRGB(r / 255, g / 255, b / 255, 'srgb')
  }
  return out
}

// Base ortonormal perpendicular a d, para repartir hijos alrededor de su padre.
function basis(d) {
  const a = Math.abs(d.y) < 0.9 ? new Vector3(0, 1, 0) : new Vector3(1, 0, 0)
  const u = new Vector3().crossVectors(d, a).normalize()
  return [u, new Vector3().crossVectors(d, u)]
}

export default function ShuiGraph3D({ data, onFocus, onOpenSpecies, onFail, controls: extra }) {
  const wrapRef = useRef(null)
  const apiRef = useRef({})
  const onFocusRef = useRef(onFocus); onFocusRef.current = onFocus
  const onOpenRef = useRef(onOpenSpecies); onOpenRef.current = onOpenSpecies
  const onFailRef = useRef(onFail); onFailRef.current = onFail

  useEffect(() => {
    if (!data?.nodes?.length) return
    const wrap = wrapRef.current
    const reduceMotion = window.matchMedia('(prefers-reduced-motion: reduce)').matches
    let dirty = true, visible = true   // dirty: hay que volver a dibujar

    let renderer
    try {
      renderer = new WebGLRenderer({ antialias: true, alpha: true, premultipliedAlpha: true })
    } catch {
      onFailRef.current?.()
      return
    }
    renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, 2))
    renderer.setClearColor(0x000000, 0)
    const canvas = renderer.domElement
    wrap.appendChild(canvas)
    const labels = new CSS2DRenderer()
    labels.domElement.className = 'graph3d-labels'
    wrap.appendChild(labels.domElement)

    const scene = new Scene()
    scene.fog = new Fog(0xffffff, 1, 2)
    const camera = new PerspectiveCamera(40, 1, 1, 4000)

    // ── Datos y posiciones iniciales ──
    const nodes = data.nodes.map((n) => ({ ...n }))
    const byId = Object.fromEntries(nodes.map((n) => [n.id, n]))
    const childrenOf = {}
    for (const l of data.links) (childrenOf[l.source] ||= []).push(l.target)
    const center = byId[data.center]
    const lvl1 = (childrenOf[data.center] || []).filter((id) => byId[id])
    for (const n of nodes) n.level = 2
    for (const id of lvl1) byId[id].level = 1
    if (center) { center.level = 0; center.x = center.y = center.z = 0; center.fx = center.fy = center.fz = 0 }
    lvl1.forEach((id, i) => {
      const y = lvl1.length === 1 ? 0 : 1 - (2 * (i + 0.5)) / lvl1.length
      const r = Math.sqrt(1 - y * y), th = i * GOLDEN
      const d = new Vector3(Math.cos(th) * r, y, Math.sin(th) * r)
      Object.assign(byId[id], { x: d.x * R1, y: d.y * R1, z: d.z * R1 })
      const kids = (childrenOf[id] || []).filter((c) => byId[c])
      const [u, v] = basis(d)
      const cap = Math.min(1.1, 0.25 + 0.09 * Math.sqrt(kids.length) * Math.sqrt(12 / Math.max(lvl1.length, 1)))
      kids.forEach((cid, j) => {
        const polar = cap * Math.sqrt((j + 0.5) / kids.length), az = j * GOLDEN
        const p = d.clone().multiplyScalar(Math.cos(polar))
          .addScaledVector(u, Math.cos(az) * Math.sin(polar)).addScaledVector(v, Math.sin(az) * Math.sin(polar))
          .multiplyScalar(R2)
        Object.assign(byId[cid], { x: p.x, y: p.y, z: p.z })
      })
    })
    for (const n of nodes) if (n.x == null) { n.x = (Math.random() - 0.5) * R2; n.y = (Math.random() - 0.5) * R2; n.z = (Math.random() - 0.5) * R2 }
    const links = data.links.filter((l) => byId[l.source] && byId[l.target]).map((l) => ({ source: l.source, target: l.target }))

    const sim = forceSimulation(nodes, 3)
      .force('link', forceLink(links).id((d) => d.id).distance((l) => (l.source.level === 0 ? R1 : R2 - R1)).strength(0.4))
      .force('charge', forceManyBody().strength(-18).distanceMax(R2))
      .force('collide', forceCollide().radius((d) => DOT[d.level] + 3))
      .alpha(0.5).alphaDecay(0.05).stop()     // se avanza a mano en el bucle
    if (reduceMotion) { sim.tick(150); sim.alpha(0) }

    // ── Escena ──
    const geo = new SphereGeometry(1, 14, 10)
    const mat = new MeshBasicMaterial()
    const dots = new InstancedMesh(geo, mat, nodes.length)
    scene.add(dots)
    const linePos = new Float32Array(links.length * 6)
    const lineGeo = new BufferGeometry()
    lineGeo.setAttribute('position', new BufferAttribute(linePos, 3))
    const lineMat = new LineBasicMaterial({ transparent: links.length > 150, opacity: links.length > 150 ? 0.5 : 1 })
    const lines = new LineSegments(lineGeo, lineMat)
    scene.add(lines)

    const italic = (n) => n.rank === 'genus' || n.rank === 'species'
    const makeLabel = (n) => {
      const el = document.createElement('div')
      el.className = `graph3d-label lvl${n.level}${italic(n) ? ' it' : ''}`
      const span = document.createElement('span'); span.textContent = n.name; el.appendChild(span)
      el.addEventListener('click', () => activate(n))
      const obj = new CSS2DObject(el); obj.center.set(0, 0.5)
      scene.add(obj)
      return obj
    }
    const labelAll = nodes.length <= LEVEL1_LABELS
    for (const n of nodes) if (labelAll || n.level === 0 || (n.level === 1 && lvl1.length <= LEVEL1_LABELS)) n.label = makeLabel(n)
    let hover = null, hoverLabel = null

    // ── Color (se relee al cambiar el modo o el reino del body) ──
    const fogDepth = R2
    function recolor() {
      const dark = document.body.classList.contains('dark')
      const c = cssColors(['--paper', '--rule', '--accent', '--ink2'])
      scene.fog.color.copy(c['--paper'])
      lineMat.color.copy(c['--rule'])
      const tmp = new Color()
      nodes.forEach((n, i) => {
        if (n.rank === 'biota') tmp.copy(c['--accent'])
        else if (n.rank === 'domain') tmp.copy(c['--ink2'])
        else tmp.set(kingdomInk(n.rank === 'kingdom' ? (n.kingdom || n.name) : (data.kingdom || n.kingdom), dark))
        dots.setColorAt(i, tmp)
      })
      dots.instanceColor.needsUpdate = true
      dirty = true
    }

    // ── Posiciones ──
    const m = new Matrix4(), q = new Quaternion(), s = new Vector3(), p = new Vector3()
    function place() {
      nodes.forEach((n, i) => {
        s.setScalar(DOT[n.level]); p.set(n.x, n.y, n.z)
        dots.setMatrixAt(i, m.compose(p, q, s))
        n.label?.position.set(n.x, n.y, n.z)
      })
      dots.instanceMatrix.needsUpdate = true
      links.forEach((l, i) => {
        const a = l.source, b = l.target
        linePos.set([a.x, a.y, a.z, b.x, b.y, b.z], i * 6)
      })
      lineGeo.attributes.position.needsUpdate = true
      lineGeo.computeBoundingSphere(); dots.computeBoundingSphere()
      if (hoverLabel) hoverLabel.position.set(hover.x, hover.y, hover.z)
    }

    // ── Cámara y controles ──
    let W = 1, H = 1
    const home = () => {
      const fit = (R2 + 30) / Math.sin((camera.fov * Math.PI) / 360) / Math.min(1, camera.aspect)
      camera.position.set(0, R1 * 0.35, fit); controls.target.set(0, 0, 0); controls.update()
    }
    const controls = new OrbitControls(camera, canvas)
    controls.enableDamping = !reduceMotion
    controls.zoomToCursor = true
    controls.minDistance = 40; controls.maxDistance = 2000
    controls.autoRotate = !reduceMotion; controls.autoRotateSpeed = 0.5
    controls.addEventListener('start', () => { controls.autoRotate = false })
    controls.addEventListener('change', () => { dirty = true })
    const setSize = () => {
      W = wrap.clientWidth || 1; H = wrap.clientHeight || 1
      renderer.setSize(W, H, false); labels.setSize(W, H)
      camera.aspect = W / H; camera.updateProjectionMatrix(); dirty = true
    }
    setSize(); home()

    const dolly = (f) => {
      const off = camera.position.clone().sub(controls.target).multiplyScalar(f)
      const d = Math.min(controls.maxDistance, Math.max(controls.minDistance, off.length()))
      camera.position.copy(controls.target).add(off.setLength(d)); controls.update()
    }
    apiRef.current = { zoomIn: () => dolly(1 / 1.4), zoomOut: () => dolly(1.4), reset: () => { controls.autoRotate = false; home() } }

    // ── Puntero: clic sin arrastre centra/abre; encima, rótulo ──
    const proj = new Vector3()
    const nodeAt = (e) => {
      const b = canvas.getBoundingClientRect(); const sx = e.clientX - b.left, sy = e.clientY - b.top
      let best = null, bestD = Infinity
      for (const n of nodes) {
        proj.set(n.x, n.y, n.z).project(camera)
        if (proj.z > 1) continue
        const px = (proj.x + 1) / 2 * W, py = (1 - proj.y) / 2 * H
        const dist = Math.hypot(px - sx, py - sy)
        // a igual distancia en pantalla gana el más cercano a la cámara
        const score = dist + proj.z * 4
        if (dist <= PICK_PX && score < bestD) { best = n; bestD = score }
      }
      return best
    }
    function activate(n) {
      if (n.rank === 'species' && n.key) onOpenRef.current?.(n.key)
      else if (n.rank === 'biota') onFocusRef.current?.(null)
      else if (n.key != null && n.id !== data.center) onFocusRef.current?.(n)
    }
    let down = null
    const onDown = (e) => { if (e.isPrimary) down = { x: e.clientX, y: e.clientY } }
    const onUp = (e) => {
      if (!down || !e.isPrimary) return
      const moved = Math.hypot(e.clientX - down.x, e.clientY - down.y) > 4
      down = null
      if (moved) return
      const n = nodeAt(e); if (n) activate(n)
    }
    const onMove = (e) => {
      if (e.buttons) return
      const n = nodeAt(e)
      canvas.style.cursor = n ? 'pointer' : 'grab'
      if (n === hover) return
      if (hoverLabel) { scene.remove(hoverLabel); hoverLabel.element.remove(); hoverLabel = null }
      hover = n
      if (n && !n.label) { hoverLabel = makeLabel(n); hoverLabel.element.classList.add('hover') }
      if (n) hoverLabel?.position.set(n.x, n.y, n.z)
      dirty = true
    }
    canvas.addEventListener('pointerdown', onDown)
    canvas.addEventListener('pointerup', onUp)
    canvas.addEventListener('pointermove', onMove)
    const onLost = (e) => { e.preventDefault(); onFailRef.current?.() }
    canvas.addEventListener('webglcontextlost', onLost)

    // ── Bucle: solo en pantalla y con la pestaña visible ──
    recolor(); place()
    const cam = new Vector3()
    function frame() {
      if (sim.alpha() > sim.alphaMin()) { sim.tick(); place(); dirty = true }
      controls.update()   // amortiguación y giro automático; dispara 'change' si mueve
      if (!dirty) return
      dirty = false
      // La niebla sigue a la cámara: lo del frente en tinta plena, lo de atrás hacia el papel.
      const dist = camera.position.distanceTo(controls.target)
      scene.fog.near = Math.max(1, dist - fogDepth * 0.4); scene.fog.far = dist + fogDepth * 1.6
      // Rótulos: el que está bajo el puntero, luego el centro, luego del más cercano al más
      // lejano; uno que chocaría en pantalla con otro ya puesto se oculta (como en el 2D).
      const shown = []
      for (const n of nodes) {
        const lb = n.label || (n === hover ? hoverLabel : null)
        if (!lb) continue
        proj.set(n.x, n.y, n.z).project(camera)
        shown.push({ n, lb, z: proj.z, x: (proj.x + 1) / 2 * W, y: (1 - proj.y) / 2 * H })
      }
      shown.sort((a, b) => (b.n === hover) - (a.n === hover) || a.n.level - b.n.level || a.z - b.z)
      const placed = []
      for (const it of shown) {
        const { n, lb: { element: el } } = it
        n.w ||= el.offsetWidth; n.h ||= el.offsetHeight   // 0 mientras no se ha pintado: se reintenta
        const box = { x0: it.x + 6, x1: it.x + (n.w || 60), y0: it.y - (n.h || 14) / 2, y1: it.y + (n.h || 14) / 2 }
        const hit = n !== hover && n.level !== 0 && placed.some((b) => box.x0 < b.x1 && box.x1 > b.x0 && box.y0 < b.y1 && box.y1 > b.y0)
        el.style.visibility = hit || it.z > 1 ? 'hidden' : 'visible'
        if (hit) continue
        placed.push(box)
        const dz = cam.set(n.x, n.y, n.z).distanceTo(camera.position) - dist
        el.style.opacity = n === hover ? 1 : Math.max(0.35, Math.min(1, 1 - dz / (fogDepth * 1.4)))
      }
      renderer.render(scene, camera)
      labels.render(scene, camera)
    }
    const sync = () => renderer.setAnimationLoop(visible && !document.hidden ? frame : null)
    const io = new IntersectionObserver(([en]) => { visible = en.isIntersecting; sync() })
    io.observe(wrap)
    document.addEventListener('visibilitychange', sync)
    sync()

    const ro = new ResizeObserver(setSize); ro.observe(wrap)
    const mo = new MutationObserver(recolor)
    mo.observe(document.body, { attributes: true, attributeFilter: ['class', 'data-kingdom'] })

    return () => {
      renderer.setAnimationLoop(null)
      io.disconnect(); ro.disconnect(); mo.disconnect()
      document.removeEventListener('visibilitychange', sync)
      canvas.removeEventListener('pointerdown', onDown)
      canvas.removeEventListener('pointerup', onUp)
      canvas.removeEventListener('pointermove', onMove)
      canvas.removeEventListener('webglcontextlost', onLost)
      sim.stop(); controls.dispose()
      geo.dispose(); mat.dispose(); dots.dispose(); lineGeo.dispose(); lineMat.dispose()
      renderer.dispose()
      canvas.remove(); labels.domElement.remove()
    }
  }, [data])

  const centerName = data?.nodes?.find((n) => n.id === data.center)?.name
  return (
    <div className="graph graph3d">
      <div ref={wrapRef} className="graph-canvas"
        aria-label={`Grafo en 3D centrado en ${centerName || 'Biota'}; la lista de abajo tiene los mismos enlaces.`} role="img" />
      <div className="graph-zoom" role="group" aria-label="Zoom del grafo">
        {extra}
        <button type="button" className="ctl" onClick={() => apiRef.current.zoomIn?.()}>Acercar</button>
        <button type="button" className="ctl" onClick={() => apiRef.current.zoomOut?.()}>Alejar</button>
        <button type="button" className="ctl" onClick={() => apiRef.current.reset?.()}>Encuadrar</button>
      </div>
    </div>
  )
}
