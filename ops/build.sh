#!/usr/bin/env bash
# Construye v2 de punta a punta. Cada etapa es reanudable o idempotente, así que
# relanzar el mismo comando tras un corte sigue donde iba.
#   bash ops/build.sh            # árbol + enriquecimiento
#   bash ops/build.sh --missing  # además baja los artículos faltantes de Wikipedia y re-casa
set -euo pipefail
cd "$(dirname "$0")/.."
PY=.venv/bin/python

[ -f biodiversity_data/backbone_extract/Taxon.tsv ] || $PY pipeline/00_download_backbone.py
$PY pipeline/01_backbone.py
# El puente de Wikidata se refresca a mano (python pipeline/02_wikidata_ids.py):
# QLever a veces está saturado y no conviene que eso tumbe el build.
[ -f biodiversity_data/wikidata/gbif_es.tsv ] || $PY pipeline/02_wikidata_ids.py
[ -f biodiversity_data/wikidata/gbif_ncbi.tsv ] || $PY pipeline/02_wikidata_ids.py gbif_ncbi.tsv
# Distribución (RF-09): la SQL download de GBIF pide GBIF_USER/GBIF_PASSWORD en .env y
# tarda de minutos a horas; se retoma sola. Para refrescarla, borrar download.json.
$PY pipeline/fetchers/gbif_occurrences_fetcher.py
[ -f biodiversity_data/wcvp/wcvp_distribution.csv ] || $PY pipeline/fetchers/wcvp_fetcher.py
# Interacciones (S8): GloBI en Zenodo, 2.4 GB a ~0.6 MB/s; retoma si se corta.
[ -f biodiversity_data/globi/pairs.parquet ] || $PY pipeline/fetchers/globi_fetcher.py
# Genoma (S8): GoaT, ~10 min; para refrescar, borrar goat/genomes.csv.
[ -f biodiversity_data/goat/genomes.csv ] || $PY pipeline/fetchers/goat_fetcher.py
# Cariotipo (S8): NCBI Datasets, ~10 mil ensamblados a 4 por segundo (~1 h); retoma.
[ -f biodiversity_data/ncbi/karyotypes.csv ] || $PY pipeline/fetchers/ncbi_karyotype_fetcher.py
$PY pipeline/03_enrich.py

if [ "${1:-}" = "--missing" ]; then
  $PY pipeline/fetchers/wikipedia_fetcher.py --missing es
  $PY pipeline/fetchers/wikipedia_fetcher.py --missing en
  $PY pipeline/03_enrich.py
fi
