"""Extracción de interacciones con un LLM local (RF-06; prueba en S8, prompt v2 en S9).

    python pipeline/llm/extract_sample.py muestra [--n 200]   # elige textos
    python pipeline/llm/extract_sample.py extraer [--modelo principal] [--todo]
    python pipeline/llm/extract_sample.py medir [--modelo principal] [--version v2]
    python pipeline/llm/etiquetar.py                          # página para etiquetar (8038)

- `muestra`: especies animales con resumen de Wikipedia en inglés, mitad con interacciones de
  GloBI y mitad sin (para ver qué inventa el modelo cuando no hay nada). Escribe muestra.jsonl.
- `extraer`: pide a Wicker (API compatible con OpenAI; WICKER_URL y WICKER_KEY en .env) los
  tríos de cada texto en JSON con esquema fijo. Guarda una línea por texto en
  extraido-<modelo>-<versión>.jsonl y retoma donde iba. Ante 503/429 espera lo que diga
  `Retry-After`. Solo manda los textos que pasan el filtro por palabras clave (en la muestra de
  800 deja 30 % de los textos y 252 de 253 tríos); `--todo` lo apaga.
- `medir`: cruza los tríos extraídos con etiquetas.csv (llave texto + sujeto + tipo + objeto, la
  que escribe etiquetar.py) y da la precisión; los tríos sin etiqueta se cuentan aparte.

Un trío solo cuenta si su frase de origen aparece textual en el texto (como verifica Doll):
lo que no se pueda citar se descarta antes de medir.
"""
import argparse
import csv
import json
import os
import random
import re
import sys
import time
from pathlib import Path

import duckdb
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA, ENRICHED, REPO, SYNONYMS, TAXA  # noqa: E402

OUT = DATA / "llm"
SAMPLE = OUT / "muestra.jsonl"
LABELS = OUT / "etiquetas.csv"
VERSION = "v2"
TYPES = ["eats", "pollinates", "visitsFlowersOf", "dispersesSeedsOf", "parasiteOf", "pathogenOf",
         "vectorOf", "hasHost", "mycorrhizaOf", "epiphyteOf", "mutualistOf", "symbiontOf"]
SCHEMA = {
    "type": "object",
    "properties": {"interactions": {"type": "array", "items": {
        "type": "object",
        "properties": {"subject": {"type": "string"}, "type": {"enum": TYPES},
                       "object": {"type": "string"}, "quote": {"type": "string"}},
        "required": ["subject", "type", "object", "quote"]}}},
    "required": ["interactions"],
}
# Palabras que anuncian una interacción. Sin ellas el texto casi nunca da tríos.
KEYWORDS = re.compile(
    r"\b(feed|fed|eat|ate|prey|predat|diet|forag|graz|brows|pollinat|nectar|parasit|host|larva"
    r"|caterpillar|food plant|seed dispers|symbio|mutualis|vector|transmit|pathogen|infect"
    r"|mycorrh|epiphyt|scaveng|hunt|consum)", re.I)
# v2 corrige lo que salió mal en la muestra de S8: hasHost al revés en ~la mitad, objetos que son
# grupos ("grasses", "zooplankton") y nombres comunes cuando el texto sí daba el científico.
PROMPT = """Extract ecological interactions between organisms stated in the text.

Types (A is the subject, B the object):
- eats: A eats, preys on or feeds on B.
- pollinates: A pollinates B. visitsFlowersOf: A visits flowers of B without pollination stated.
- dispersesSeedsOf: A disperses seeds of B.
- parasiteOf / pathogenOf: A is a parasite of / causes disease in B.
- vectorOf: A transmits B (a pathogen) to hosts.
- hasHost: A lives on or inside B, its host. A is the guest, never the host. "The flea is found
  on cats" gives subject flea, hasHost, object cats. If A harms B as a parasite, use parasiteOf.
- mycorrhizaOf, epiphyteOf, mutualistOf, symbiontOf: A is that to B.

Rules:
- Subject and object must be specific organisms: a species or a genus. Write the scientific name
  when the text gives it anywhere, otherwise the specific common name exactly as written
  ("red fox"). Skip broad groups such as grasses, insects, fish, zooplankton, small mammals,
  birds, plants, algae or "other species".
- "It", "this species", "the larvae", "adults" and the like refer to {name}: write {name}.
- Direction: "B is eaten by A" is still subject A, eats, object B.
- quote is the exact sentence from the text that states it, copied verbatim.
- Only interactions the text states; never infer from general knowledge.
- If there are none, return {{"interactions": []}}.

Example: "The caterpillars feed on Quercus robur and other oaks. Adults are taken by bats."
gives {{"interactions": [{{"subject": "{name}", "type": "eats", "object": "Quercus robur",
"quote": "The caterpillars feed on Quercus robur and other oaks."}}]}} (oaks and bats are groups).

Text about {name}:
{text}"""


def env():
    vals = {}
    dotenv = REPO / ".env"
    for line in dotenv.read_text(encoding="utf-8").splitlines() if dotenv.exists() else []:
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            vals[k.strip()] = v.strip()
    url, key = os.getenv("WICKER_URL", vals.get("WICKER_URL")), os.getenv("WICKER_KEY", vals.get("WICKER_KEY"))
    if not url or not key:
        sys.exit("faltan WICKER_URL y WICKER_KEY en .env")
    return url.rstrip("/").removesuffix("/v1"), key   # acepta la base con o sin /v1


def sample_path(version):
    # "reinos": muestra de la corrida por lotes fuera de Animalia (S9), con su propio archivo.
    return OUT / ("muestra-reinos.jsonl" if version == "reinos" else "muestra.jsonl")


def extraction_path(model, version=VERSION):
    # v1 (S8) quedó como extraido-<modelo>.jsonl.
    return OUT / (f"extraido-{model}.jsonl" if version == "v1" else f"extraido-{model}-{version}.jsonl")


def label_key(text_id, subject, type_, obj):
    return (str(text_id), subject.strip().lower(), type_, obj.strip().lower())


def grounded(x, item):
    """La cita está en el texto y los dos organismos también: cada uno aparece escrito en el texto
    o es la especie de la ficha (que el texto nombra con "it" o "the larvae"). No se exige que
    estén en la cita porque el texto da el nombre científico o un sinónimo en otra frase. Corta
    los nombres inventados (el modelo puso *Schinus* con una cita sobre naranjas)."""
    quote = x.get("quote") or ""
    if not quote or quote not in item["text"]:
        return False
    text, name = item["text"].lower(), item["name"].lower()
    subj, obj = x["subject"].strip().lower(), x["object"].strip().lower()
    return subj != obj and all(end == name or end in text for end in (subj, obj))


def sample(n):
    con = duckdb.connect()
    rows = con.execute(f"""
        WITH texts AS (
            SELECT w.taxonID, t.name, w.text
            FROM read_parquet('{(ENRICHED / 'wikipedia.parquet').as_posix()}') w
            JOIN read_parquet('{TAXA.as_posix()}') t USING (taxonID)
            WHERE w.lang = 'en' AND t.rank = 'species' AND t.kingdom = 'Animalia'
              AND length(w.text) BETWEEN 400 AND 6000
            QUALIFY row_number() OVER (PARTITION BY w.taxonID ORDER BY length(w.text) DESC) = 1
        ), globi AS (
            SELECT DISTINCT taxonID FROM read_parquet('{(ENRICHED / 'globi_names.parquet').as_posix()}')
        )
        SELECT x.*, g.taxonID IS NOT NULL AS in_globi FROM texts x LEFT JOIN globi g USING (taxonID)
    """).fetchall()
    rng = random.Random("linneo:8.2")
    with_g = [r for r in rows if r[3]]
    without = [r for r in rows if not r[3]]
    pick = rng.sample(with_g, n // 2) + rng.sample(without, n - n // 2)
    OUT.mkdir(parents=True, exist_ok=True)
    with open(SAMPLE, "w", encoding="utf-8") as f:
        for i, (key, name, text, g) in enumerate(pick):
            f.write(json.dumps({"id": i, "taxonID": key, "name": name, "text": text,
                                "in_globi": g}, ensure_ascii=False) + "\n")
    print(f"{len(pick)} textos en {SAMPLE} ({len(with_g):,} con GloBI, {len(without):,} sin)")


def ask(url, key, model, item):
    body = {"model": model, "temperature": 0,
            "messages": [{"role": "user", "content": PROMPT.format(name=item["name"], text=item["text"])}],
            "response_format": {"type": "json_schema",
                                "json_schema": {"name": "interactions", "schema": SCHEMA}}}
    # Wicker caído, reiniciándose o sin turno no es un error del texto: se espera y se reintenta
    # (en una corrida de días pasa). Un 4xx o un JSON roto sí se registran como error del texto.
    wait = 30
    while True:
        try:
            r = requests.post(f"{url}/v1/chat/completions", json=body, timeout=600,
                              headers={"Authorization": f"Bearer {key}"})
        except (requests.ConnectionError, requests.Timeout):
            time.sleep(wait)
            wait = min(wait * 2, 600)
            continue
        if r.status_code in (429, 503) or r.status_code >= 500:
            time.sleep(int(r.headers.get("Retry-After", str(wait))))
            wait = min(wait * 2, 600)
            continue
        r.raise_for_status()
        return json.loads(r.json()["choices"][0]["message"]["content"])["interactions"]


def extract(model, everything):
    url, key = env()
    dest = extraction_path(model)
    done = {json.loads(l)["id"] for l in dest.open(encoding="utf-8")} if dest.exists() else set()
    items = [json.loads(l) for l in SAMPLE.open(encoding="utf-8")]
    with open(dest, "a", encoding="utf-8") as f:
        for item in items:
            if item["id"] in done:
                continue
            if not everything and not KEYWORDS.search(item["text"]):
                f.write(json.dumps({"id": item["id"], "seconds": 0, "raw": 0, "interactions": [],
                                    "error": None, "filtered": True}) + "\n")
                continue
            t0 = time.time()
            try:
                found = ask(url, key, model, item)
                error = None
            except (requests.RequestException, ValueError, KeyError) as e:
                found, error = [], str(e)[:200]
            kept = [x for x in found if grounded(x, item)]
            f.write(json.dumps({"id": item["id"], "seconds": round(time.time() - t0, 1),
                                "raw": len(found), "interactions": kept, "error": error},
                               ensure_ascii=False) + "\n")
            f.flush()
            print(f"{item['id']}: {len(kept)}/{len(found)} en {time.time() - t0:.1f} s", flush=True)


def resume_rows(path):
    """Filas ya escritas. Un apagón a media escritura deja la última línea cortada o en ceros
    (pasó el 2026-12-04): esa cola se recorta del archivo y el texto se vuelve a pedir. Una línea
    rota en medio no es un apagón: ahí se detiene."""
    if not path.exists():
        return []
    lines = path.read_bytes().split(b"\n")
    rows, good_bytes, offset = [], 0, 0
    for i, line in enumerate(lines):
        offset += len(line) + 1
        if not line.strip():
            continue
        try:
            rows.append(json.loads(line))
            good_bytes = offset
        except ValueError:
            if any(x.strip(b"\x00 \r") for x in lines[i + 1:]):
                sys.exit(f"{path}: línea {i + 1} rota en medio del archivo; revisar a mano")
            print(f"{path.name}: cola dañada desde la línea {i + 1}, se recorta", flush=True)
            with open(path, "r+b") as f:
                f.truncate(good_bytes)
            break
    return rows


def sample_kingdoms(model, n):
    """Textos de la corrida por lotes fuera de Animalia, al azar, hasta juntar n tríos: la
    precisión de v2 se midió solo en animales. Escribe muestra-reinos.jsonl (con el texto) y
    extraido-<modelo>-reinos.jsonl para `etiquetar.py --version reinos`. Los id empiezan en
    100000 para no chocar en etiquetas.csv con los de la muestra de animales."""
    rows = [r for r in resume_rows(OUT / f"lote-{model}-{VERSION}.jsonl")
            if r["kingdom"] != "Animalia" and r["interactions"]]
    random.Random("linneo:s9-reinos").shuffle(rows)
    pick, total = [], 0
    for r in rows:
        if total >= n:
            break
        pick.append(r)
        total += len(r["interactions"])
    texts = dict(duckdb.sql(f"""
        SELECT taxonID, left(text, 8000) FROM read_parquet('{(ENRICHED / 'wikipedia.parquet').as_posix()}')
        WHERE lang = 'en' AND taxonID IN ({", ".join(str(r["taxonID"]) for r in pick)})
        QUALIFY row_number() OVER (PARTITION BY taxonID ORDER BY length(text) DESC) = 1
    """).fetchall())
    with open(sample_path("reinos"), "w", encoding="utf-8") as fs, \
         open(extraction_path(model, "reinos"), "w", encoding="utf-8") as fe:
        for i, r in enumerate(pick, 100000):
            fs.write(json.dumps({"id": i, "taxonID": r["taxonID"], "name": r["name"],
                                 "kingdom": r["kingdom"], "text": texts[r["taxonID"]]},
                                ensure_ascii=False) + "\n")
            fe.write(json.dumps({"id": i, "seconds": r["seconds"], "raw": r["raw"],
                                 "interactions": r["interactions"], "error": r["error"]},
                                ensure_ascii=False) + "\n")
    print(f"{len(pick)} textos, {total} tríos de {len(rows):,} textos fuera de Animalia")


def batch(model, limit):
    """Todos los resúmenes de Wikipedia en inglés de especies (uno por especie, el más largo) que
    pasan el filtro. Una línea por texto en lote-<modelo>-<versión>.jsonl con su taxonID; al
    relanzar salta los que ya están, así que sobrevive a reinicios de Pixilate."""
    url, key = env()
    dest = OUT / f"lote-{model}-{VERSION}.jsonl"
    done = {r["taxonID"] for r in resume_rows(dest)}
    rows = duckdb.sql(f"""
        SELECT w.taxonID, t.name, t.kingdom, left(w.text, 8000) AS text
        FROM read_parquet('{(ENRICHED / 'wikipedia.parquet').as_posix()}') w
        JOIN read_parquet('{TAXA.as_posix()}') t USING (taxonID)
        WHERE w.lang = 'en' AND t.rank = 'species'
        QUALIFY row_number() OVER (PARTITION BY w.taxonID ORDER BY length(w.text) DESC) = 1
        ORDER BY w.taxonID
    """).fetchall()
    todo = [r for r in rows if r[0] not in done and KEYWORDS.search(r[3])][:limit]
    print(f"{len(rows):,} textos; {len(done):,} hechos; faltan {len(todo):,} que pasan el filtro",
          flush=True)
    t_start = time.time()
    with open(dest, "a", encoding="utf-8") as f:
        for n, (taxon, name, kingdom, text) in enumerate(todo, 1):
            item = {"name": name, "text": text}
            t0 = time.time()
            try:
                found, error = ask(url, key, model, item), None
            except (requests.RequestException, ValueError, KeyError) as e:
                found, error = [], str(e)[:200]
            f.write(json.dumps({"taxonID": taxon, "name": name, "kingdom": kingdom,
                                "seconds": round(time.time() - t0, 1), "raw": len(found),
                                "interactions": [x for x in found if grounded(x, item)],
                                "error": error}, ensure_ascii=False) + "\n")
            f.flush()
            if n % 500 == 0 or n == len(todo):
                rate = n / (time.time() - t_start)
                print(f"{n:,}/{len(todo):,}, {rate * 3600:,.0f} por hora, "
                      f"faltan ~{(len(todo) - n) / rate / 3600:.1f} h", flush=True)


def read_labels():
    if not LABELS.exists():
        return {}
    return {label_key(r["id"], r["sujeto"], r["tipo"], r["objeto"]): r
            for r in csv.DictReader(LABELS.open(encoding="utf-8"))}


def load_trios(model, version):
    """Filas de la extracción y sus tríos (id del texto, trío, texto), pasados otra vez por
    `grounded`: así las extracciones viejas se miden con la misma regla que las nuevas."""
    texts = {d["id"]: d for d in map(json.loads, sample_path(version).open(encoding="utf-8"))}
    rows = [json.loads(l) for l in extraction_path(model, version).open(encoding="utf-8")]
    trios = [(r["id"], x, texts[r["id"]]) for r in rows for x in r["interactions"]
             if grounded(x, texts[r["id"]])]
    return rows, trios


def measure(model, version):
    rows, trios = load_trios(model, version)
    asked = [r for r in rows if not r.get("filtered")]
    secs = sorted(r["seconds"] for r in asked)
    print(f"{len(rows)} textos ({len(asked)} pasaron el filtro); {sum(r['raw'] for r in rows)} tríos, "
          f"{len(trios)} con cita y nombres en el texto; mediana {secs[len(secs) // 2]} s por texto; "
          f"errores {sum(bool(r['error']) for r in rows)}")
    labels = read_labels()
    marks = [labels.get(label_key(i, x["subject"], x["type"], x["object"]), {}).get("correcto", "")
             for i, x, _ in trios]
    judged = [m for m in marks if m in ("0", "1")]
    missing = len(marks) - len(judged)
    if not judged:
        print("sin etiquetas para estos tríos: python pipeline/llm/etiquetar.py")
        return
    ok = judged.count("1")
    print(f"precisión {ok}/{len(judged)} = {ok / len(judged):.1%} (meta ≥ 80 %); "
          f"{missing} tríos sin etiquetar")
    by_type = {}
    for (_, x, _), m in zip(trios, marks):
        if m in ("0", "1"):
            by_type.setdefault(x["type"], []).append(m == "1")
    for t, v in sorted(by_type.items(), key=lambda kv: -len(kv[1])):
        print(f"  {t:18} {sum(v)}/{len(v)}")
    # La meta vale sobre lo que se publicaría: los tríos cuyos dos extremos casan con un nodo.
    if TAXA.exists():
        resolve = name_resolver()
        edge = [m for (_, x, doc), m in zip(trios, marks) if m in ("0", "1")
                and all(resolve(end, doc) for end in (x["subject"], x["object"]))]
        if edge:
            print(f"publicables (los dos extremos casan): {edge.count('1')}/{len(edge)} = "
                  f"{edge.count('1') / len(edge):.1%}")


def name_resolver():
    """nombre → taxonID: la especie de la ficha, un nombre de nodo sin homónimos o un sinónimo sin
    homónimos (aproximación de match.py, que además acota por reino)."""
    from match import name_map
    nodes = name_map()
    synonyms = dict(duckdb.sql(f"""
        SELECT lower(name), any_value(acceptedID) FROM read_parquet('{SYNONYMS.as_posix()}')
        GROUP BY lower(name) HAVING count(DISTINCT acceptedID) = 1
    """).fetchall())

    def resolve(end, doc):
        end = end.strip().lower()
        if end == doc["name"].lower():
            return doc["taxonID"]
        return nodes.get(end) or synonyms.get(end)
    return resolve


def main():
    p = argparse.ArgumentParser()
    p.add_argument("paso", choices=["muestra", "extraer", "medir", "lote", "muestra-reinos"])
    p.add_argument("--limite", type=int, default=None, help="lote: solo los primeros N (prueba)")
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--modelo", default="principal")
    p.add_argument("--version", default=VERSION,
                   help="v1 = la extracción de S8; reinos = la muestra fuera de Animalia")
    p.add_argument("--todo", action="store_true", help="no filtrar por palabras clave")
    a = p.parse_args()
    {"muestra": lambda: sample(a.n), "extraer": lambda: extract(a.modelo, a.todo),
     "medir": lambda: measure(a.modelo, a.version),
     "lote": lambda: batch(a.modelo, a.limite),
     "muestra-reinos": lambda: sample_kingdoms(a.modelo, a.n)}[a.paso]()


if __name__ == "__main__":
    main()
