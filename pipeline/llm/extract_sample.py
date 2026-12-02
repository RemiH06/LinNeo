"""Prueba de extracción de interacciones con un LLM local (S8, iteración 8.2, RF-06).

    python pipeline/llm/extract_sample.py muestra [--n 200]   # elige textos
    python pipeline/llm/extract_sample.py extraer [--modelo principal]
    python pipeline/llm/extract_sample.py medir               # contra etiquetas.csv

- `muestra`: especies animales con resumen de Wikipedia en inglés, mitad con interacciones de
  GloBI y mitad sin (para ver qué inventa el modelo cuando no hay nada). Escribe muestra.jsonl.
- `extraer`: pide a Wicker (API compatible con OpenAI; WICKER_URL y WICKER_KEY en .env) los
  tríos de cada texto en JSON con esquema fijo. Guarda una línea por texto en
  extraido-<modelo>.jsonl y retoma donde iba. Ante 503/429 espera lo que diga `Retry-After`.
- `medir`: etiquetas.csv (a mano: texto_id, sujeto, tipo, objeto, correcto 1/0) da la
  precisión; también reporta cuántos tríos casan con GloBI y la velocidad por texto.

Un trío solo cuenta si su frase de origen aparece textual en el texto (como verifica Doll):
lo que no se pueda citar se descarta antes de medir.
"""
import argparse
import csv
import json
import os
import random
import sys
import time
from pathlib import Path

import duckdb
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA, ENRICHED, REPO, TAXA  # noqa: E402

OUT = DATA / "llm"
SAMPLE = OUT / "muestra.jsonl"
LABELS = OUT / "etiquetas.csv"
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
PROMPT = """Extract ecological interactions between organisms stated in the text.
Types: eats (predation or diet), pollinates, visitsFlowersOf, dispersesSeedsOf, parasiteOf,
pathogenOf, vectorOf, hasHost, mycorrhizaOf, epiphyteOf, mutualistOf, symbiontOf.
Rules:
- subject and object are organisms named in the text, as scientific names when the text gives
  them, otherwise the common name exactly as written.
- Direction: "A eats B" means A is the eater. "B is eaten by A" is still subject A.
- quote is the exact sentence from the text that states it, copied verbatim.
- Only interactions the text states; never infer from general knowledge.
- If there are none, return {{"interactions": []}}.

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
    while True:
        r = requests.post(f"{url}/v1/chat/completions", json=body, timeout=600,
                          headers={"Authorization": f"Bearer {key}"})
        if r.status_code in (429, 503):
            time.sleep(int(r.headers.get("Retry-After", "30")))
            continue
        r.raise_for_status()
        return json.loads(r.json()["choices"][0]["message"]["content"])["interactions"]


def extract(model):
    url, key = env()
    dest = OUT / f"extraido-{model}.jsonl"
    done = {json.loads(l)["id"] for l in dest.open(encoding="utf-8")} if dest.exists() else set()
    items = [json.loads(l) for l in SAMPLE.open(encoding="utf-8")]
    with open(dest, "a", encoding="utf-8") as f:
        for item in items:
            if item["id"] in done:
                continue
            t0 = time.time()
            try:
                found = ask(url, key, model, item)
                error = None
            except (requests.RequestException, ValueError, KeyError) as e:
                found, error = [], str(e)[:200]
            # Lo que no se puede citar textual se descarta.
            kept = [x for x in found if x.get("quote") and x["quote"] in item["text"]]
            f.write(json.dumps({"id": item["id"], "seconds": round(time.time() - t0, 1),
                                "raw": len(found), "interactions": kept, "error": error},
                               ensure_ascii=False) + "\n")
            f.flush()
            print(f"{item['id']}: {len(kept)}/{len(found)} en {time.time() - t0:.1f} s", flush=True)


def measure(model):
    rows = [json.loads(l) for l in (OUT / f"extraido-{model}.jsonl").open(encoding="utf-8")]
    total = sum(len(r["interactions"]) for r in rows)
    raw = sum(r["raw"] for r in rows)
    secs = sorted(r["seconds"] for r in rows)
    print(f"{len(rows)} textos; {raw} tríos, {total} con cita textual; "
          f"mediana {secs[len(secs) // 2]} s por texto; errores {sum(bool(r['error']) for r in rows)}")
    if not LABELS.exists():
        print(f"sin {LABELS}: etiqueta a mano para medir precisión")
        return
    labels = list(csv.DictReader(LABELS.open(encoding="utf-8")))
    ok = sum(l["correcto"] == "1" for l in labels)
    print(f"precisión {ok}/{len(labels)} = {ok / len(labels):.1%} (meta ≥ 80 %)")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("paso", choices=["muestra", "extraer", "medir"])
    p.add_argument("--n", type=int, default=200)
    p.add_argument("--modelo", default="principal")
    a = p.parse_args()
    {"muestra": lambda: sample(a.n), "extraer": lambda: extract(a.modelo),
     "medir": lambda: measure(a.modelo)}[a.paso]()


if __name__ == "__main__":
    main()
