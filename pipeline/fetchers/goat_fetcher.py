"""Genoma por especie (S8, RF-02): GoaT, Genomes on a Tree (Challis et al. 2023,
Wellcome Open Research 8:24, doi 10.12688/wellcomeopenres.18658.1).

    python pipeline/fetchers/goat_fetcher.py

- Una consulta por campo a la API v2 (`/search`, taxonomía NCBI, solo especies eucariontes):
  GoaT devuelve las especies que tienen ese campo y la paginación se corta en 10 mil, así
  que se pide todo de una vez (`size` grande).
- Aun con `includeEstimates=false`, una especie trae valores estimados por sus ancestros en
  los otros campos (el TSV no los distingue). Por eso se lee JSON y se guarda cada valor solo
  si su `aggregation_source` es `direct` o `descendant` (de sus subespecies).
- La llave es el taxid de NCBI; 03_enrich la pasa a GBIF por Wikidata (P685 <-> P846) y, si
  no, por nombre.

Salida (biodiversity_data/goat/): genomes.csv y version.txt (fecha de la consulta).
"""
import csv
import datetime
import sys
import urllib.parse
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA  # noqa: E402

API = "https://goat.genomehubs.org/api/v2/search"
OUT = DATA / "goat"
# Campos pedidos juntos (comparten especies) -> columnas de salida.
GROUPS = [
    ["genome_size"],
    ["chromosome_number"],
    ["haploid_number"],
    ["assembly_level", "assembly_span"],
]
KEEP = {"direct", "descendant"}
COLUMNS = ["ncbi", "name", "genome_size", "chromosome_number", "haploid_number",
           "assembly_level", "assembly_span"]


def fetch(fields):
    params = {"query": "tax_tree(2759) AND tax_rank(species)", "result": "taxon",
              "taxonomy": "ncbi", "includeEstimates": "false", "fields": ",".join(fields),
              "size": 500000}
    # GoaT rechaza el `+` de requests para los espacios: pide %20.
    query = urllib.parse.urlencode(params, quote_via=urllib.parse.quote)
    r = requests.get(f"{API}?{query}", timeout=900)
    r.raise_for_status()
    data = r.json()
    hits, results = data["status"]["hits"], data["results"]
    if len(results) != hits:
        sys.exit(f"{fields}: llegaron {len(results)} de {hits}")
    return results


def source(field):
    s = field.get("aggregation_source")
    return s[0] if isinstance(s, list) else s


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    rows = {}
    for fields in GROUPS:
        kept = 0
        for hit in fetch(fields):
            r = hit["result"]
            # Algunos taxones provisionales (Darwin Tree of Life, "daEriAcer") no tienen
            # taxid de NCBI: no hay con qué casarlos.
            if not str(r["taxon_id"]).isdigit():
                continue
            for name in fields:
                f = r["fields"].get(name)
                if f and source(f) in KEEP and f.get("value") is not None:
                    row = rows.setdefault(r["taxon_id"], {"ncbi": r["taxon_id"],
                                                         "name": r["scientific_name"]})
                    row[name] = f["value"]
                    kept += 1
        print(f"{','.join(fields)}: {kept:,} valores directos", flush=True)
    tmp = OUT / "genomes.csv.tmp"
    with open(tmp, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, COLUMNS)
        w.writeheader()
        w.writerows(sorted(rows.values(), key=lambda x: int(x["ncbi"])))
    tmp.replace(OUT / "genomes.csv")
    (OUT / "version.txt").write_text(datetime.date.today().isoformat() + "\n", encoding="utf-8")
    print(f"{len(rows):,} especies en {OUT / 'genomes.csv'}")


if __name__ == "__main__":
    main()
