"""Vista previa al compartir (RF-10): HTML mínimo con Open Graph para los bots que arman
tarjetas (WhatsApp, Telegram, Mastodon, Bluesky, Slack, Discord...).

El sitio es una SPA: a cualquier ruta le sirve el mismo index.html, y un bot no corre
JavaScript. Caddy manda aquí solo a esos bots (por User-Agent); las personas siguen
recibiendo la SPA. Cada tarjeta sale de una consulta corta por llave.
"""
import html
import json
import re
from pathlib import Path

from . import queries

SITE = "https://linneo.remlam.dev"
DEFAULT_IMAGE = f"{SITE}/og.png"
DEFAULT = {
    "title": "LinNeo · el árbol de la vida",
    "description": ("Explora 2.6 millones de especies en el árbol de la vida de GBIF: fotos, "
                    "sonidos, textos y en qué países tienen registros."),
}
RANK_ES = {"domain": "Dominio", "kingdom": "Reino", "phylum": "Filo", "class": "Clase",
           "order": "Orden", "family": "Familia", "genus": "Género", "species": "Especie",
           "biota": "Biota"}
COUNTRIES = json.loads((Path(__file__).with_name("countries_es.json")).read_text(encoding="utf-8"))
COMMONS = re.compile(r"^https://upload\.wikimedia\.org/wikipedia/commons/([0-9a-f])/([0-9a-f]{2})/([^/]+)$")
DESC_MAX = 220


def commons_thumb(url, width=1280):
    """Miniatura de Commons (un original pesa varios MB y WhatsApp descarta las imágenes grandes)."""
    m = COMMONS.match(url or "")
    if not m:
        return None
    a, ab, name = m.groups()
    ext = name.rsplit(".", 1)[-1].lower()
    if ext not in ("jpg", "jpeg", "png", "webp", "gif", "svg"):
        return None
    suffix = ".png" if ext == "svg" else ""
    return f"https://upload.wikimedia.org/wikipedia/commons/thumb/{a}/{ab}/{name}/{width}px-{name}{suffix}"


def clip(text, n=DESC_MAX):
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", text or "")).strip()
    return text if len(text) <= n else text[: n - 1].rsplit(" ", 1)[0] + "…"


def _species(key):
    rows = queries._run("""
        MATCH (s:Taxon:Species {taxonID: $key})
        OPTIONAL MATCH (f:Family)-[:HAS_CHILD*1..2]->(s)
        RETURN s.name AS name, s.kingdom AS kingdom, f.name AS family,
               s.commonNames AS names, s.commonNamesLanguages AS langs,
               COUNT { (s)-[:FOUND_IN]->() } AS countries,
               head(COLLECT { MATCH (s)-[:HAS_MEDIA]->(m) WHERE m.media_type = 'image'
                              AND m.url STARTS WITH 'https://upload.wikimedia.org/wikipedia/commons/'
                              RETURN m.url LIMIT 1 }) AS image,
               COLLECT { MATCH (s)-[:HAS_DESCRIPTION]->(d) WHERE d.type = 'summary'
                         RETURN d {.text, .lang} } AS summaries
    """, key=key)
    if not rows:
        return None
    r = rows[0]
    common = queries._by_language(r["names"] or [], r["langs"] or [])
    title = f"{r['name']} ({common[0]})" if common else r["name"]
    summary = next((d["text"] for lang in ("es", "en") for d in r["summaries"] if d["lang"] == lang), None)
    where = f"Registros en {r['countries']} {'país' if r['countries'] == 1 else 'países'}." if r["countries"] else ""
    lead = f"Especie de la familia {r['family']} ({r['kingdom']})." if r["family"] else f"Especie ({r['kingdom']})."
    return {"title": f"{title} · LinNeo", "description": clip(summary) if summary else f"{lead} {where}".strip(),
            "image": commons_thumb(r["image"]), "alt": f"{r['name']}" + (f", {common[0]}" if common else "")}


def _taxon(key, view=None):
    node = queries._taxon(key)
    if node is None:
        return None
    rank = RANK_ES.get(node["rank"], node["rank"])
    n = node["species_count"] or 0
    view_es = {"gallery": "Galería de ", "sounds": "Sonidos de ", "infographic": "Infografía de "}.get(view, "")
    desc = (f"{rank} con {n:,} especies descendientes"
            + (f" en {len(node['countries'])} países" if node["countries"] else "")
            + (f"; {node['with_image']:,} con imagen y {node['with_sound']:,} con sonido." if node["with_image"] else "."))
    return {"title": f"{view_es}{node['name']} · {rank} · LinNeo", "description": desc}


def _country(code):
    code = code.upper()
    if code not in COUNTRIES:
        return None
    rows = queries._run("MATCH (c:Country {key: $c}) RETURN coalesce(c.kingdomCounts, []) AS n", c=code)
    if not rows:
        return None
    n = sum(rows[0]["n"])
    return {"title": f"{COUNTRIES[code]} · LinNeo",
            "description": f"{n:,} especies con registros en {COUNTRIES[code]} según GBIF, de las más a las menos observadas."}


ROUTES = [
    (re.compile(r"^/species/(-?\d{1,19})/?$"), lambda m: _species(int(m[1]))),
    (re.compile(r"^/taxon/[a-z]+/(-?\d{1,19})(?:/(gallery|sounds|infographic))?/?$"), lambda m: _taxon(int(m[1]), m[2])),
    (re.compile(r"^/map/country/([A-Za-z]{2})/?$"), lambda m: _country(m[1])),
    (re.compile(r"^/creditos/?$"), lambda m: {"title": "Créditos y licencias · LinNeo",
                                              "description": "Las fuentes de datos de LinNeo, con su licencia, su cita y su DOI."}),
    (re.compile(r"^/map/?.*$"), lambda m: {"title": "Mapa · LinNeo",
                                           "description": "Explora la biodiversidad por país: especies con registros en GBIF, por reino."}),
]


def card(path):
    """Datos de la tarjeta para una ruta del sitio; las desconocidas reciben la del inicio."""
    found = None
    for pattern, build in ROUTES:
        m = pattern.match(path)
        if m:
            found = build(m)
            break
    data = {**DEFAULT, **(found or {})}
    data.setdefault("image", None)
    data["image"] = data["image"] or DEFAULT_IMAGE
    data["url"] = SITE + (path if found else "/")
    return data


def render(path):
    c = card(path)
    e = lambda s: html.escape(s or "", quote=True)
    return f"""<!doctype html>
<html lang="es"><head><meta charset="utf-8">
<title>{e(c['title'])}</title>
<meta name="description" content="{e(c['description'])}">
<link rel="canonical" href="{e(c['url'])}">
<meta property="og:site_name" content="LinNeo">
<meta property="og:locale" content="es_MX">
<meta property="og:type" content="website">
<meta property="og:url" content="{e(c['url'])}">
<meta property="og:title" content="{e(c['title'])}">
<meta property="og:description" content="{e(c['description'])}">
<meta property="og:image" content="{e(c['image'])}">
<meta property="og:image:alt" content="{e(c.get('alt') or c['title'])}">
<meta name="twitter:card" content="summary_large_image">
</head><body><h1>{e(c['title'])}</h1><p>{e(c['description'])}</p><p><a href="{e(c['url'])}">Abrir en LinNeo</a></p></body></html>
"""
