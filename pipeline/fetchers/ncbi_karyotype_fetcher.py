"""Cariotipo esquemático (S8, RF-03): largo de cada cromosoma del ensamblado de referencia.

    python pipeline/fetchers/ncbi_karyotype_fetcher.py

- NCBI Datasets v2 (datos públicos de NCBI, sin restricciones de uso). Lista los ensamblados
  de referencia de eucariontes a nivel de cromosoma o genoma completo (~10 mil) y, de cada
  uno, sus moléculas ensambladas (`role_filters=assembled-molecule`) que son cromosomas:
  fuera mitocondria, cloroplasto y plásmidos.
- Sin llave, NCBI permite 5 consultas por segundo. Cada respuesta tarda ~2 s, así que van
  3 a la vez (de una en una eran 33 por minuto, ~5 h); ante 429 o un corte, espera y repite.
- Retoma: cada ensamblado consultado queda en karyotypes.jsonl; lo ya escrito se salta.

Salida (biodiversity_data/ncbi/): karyotypes.jsonl y karyotypes.csv (ncbi, name, accession,
chromosomes y lengths separados por `|`, en el orden de NCBI).
"""
import csv
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA  # noqa: E402

API = "https://api.ncbi.nlm.nih.gov/datasets/v2"
OUT = DATA / "ncbi"
JSONL = OUT / "karyotypes.jsonl"
PAUSE = 0.25
WORKERS = 3


def get(path, **params):
    for attempt in range(6):
        try:
            r = requests.get(f"{API}/{path}", params=params, timeout=120)
        except requests.ConnectionError:   # cortes de TLS sueltos de NCBI
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 429 or r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
        time.sleep(PAUSE)
        return r.json()
    sys.exit(f"{path}: sin respuesta tras 6 intentos; vuelve a correrlo (retoma)")


def assemblies():
    """(accession, taxid, nombre) de cada ensamblado de referencia, uno por taxid."""
    seen, token = {}, None
    while True:
        params = {"filters.reference_only": "true",
                  "filters.assembly_level": ["chromosome", "complete_genome"],
                  "page_size": 1000}
        if token:
            params["page_token"] = token
        data = get("genome/taxon/2759/dataset_report", **params)
        for r in data.get("reports", []):
            taxid = str(r["organism"]["tax_id"])
            seen.setdefault(taxid, (r["accession"], taxid, r["organism"]["organism_name"]))
        token = data.get("next_page_token")
        print(f"ensamblados: {len(seen):,}", flush=True)
        if not token:
            return list(seen.values())


def chromosomes(accession):
    data = get(f"genome/accession/{accession}/sequence_reports",
               role_filters="assembled-molecule", page_size=1000)
    return [(r.get("chr_name"), r.get("length")) for r in data.get("reports", [])
            if r.get("assigned_molecule_location_type") == "Chromosome"
            and r.get("chr_name") and r.get("length")]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    done = set()
    if JSONL.exists():
        done = {json.loads(line)["accession"] for line in JSONL.open(encoding="utf-8")}
    todo = [a for a in assemblies() if a[0] not in done]
    print(f"faltan {len(todo):,} ({len(done):,} ya consultados)", flush=True)
    with JSONL.open("a", encoding="utf-8") as f, ThreadPoolExecutor(WORKERS) as pool:
        # map conserva el orden y se escribe desde este hilo: el archivo no se mezcla.
        results = pool.map(lambda a: (a, chromosomes(a[0])), todo)
        for i, ((accession, taxid, name), chrs) in enumerate(results, 1):
            f.write(json.dumps({"accession": accession, "ncbi": taxid, "name": name,
                                "chromosomes": chrs}, ensure_ascii=False) + "\n")
            f.flush()
            if i % 500 == 0:
                print(f"  {i:,}/{len(todo):,}", flush=True)
    with open(OUT / "karyotypes.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ncbi", "name", "accession", "chromosomes", "lengths"])
        for line in JSONL.open(encoding="utf-8"):
            r = json.loads(line)
            if r["chromosomes"]:
                w.writerow([r["ncbi"], r["name"], r["accession"],
                            "|".join(c for c, _ in r["chromosomes"]),
                            "|".join(str(n) for _, n in r["chromosomes"])])
    print(f"Escrito en {OUT / 'karyotypes.csv'}")


if __name__ == "__main__":
    main()
