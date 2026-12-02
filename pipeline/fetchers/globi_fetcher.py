"""Interacciones entre especies (S8, RF-04): GloBI, Global Biotic Interactions.

    python pipeline/fetchers/globi_fetcher.py            # baja (retoma) y resume
    python pipeline/fetchers/globi_fetcher.py --resumir  # solo resume lo ya bajado

- Fuente: "Global Biotic Interactions: Interpreted Data Products", Zenodo
  10.5281/zenodo.22691479 (v0.11, 2026-09-10), CC0 1.0. `interactions.parquet` (2.4 GB,
  24.4 M filas) trae nombres ya alineados por GloBI (especie, género, reino) en ambos lados,
  pero sus IDs son de COL, EOL, NCBI, PBDB…, no de GBIF: LinNeo casa por nombre y reino.
- Lo refutado viene en otro archivo (no se baja); aun así se filtra `argumentTypeId`.

Salida (biodiversity_data/globi/): `pairs.parquet` con una fila por
(sujeto, tipo, objeto), donde sujeto y objeto son "nombre|reino" de especie o género,
y `datasets.tsv` (conjuntos de origen, para créditos).
"""
import sys
from pathlib import Path

import duckdb
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA  # noqa: E402

RECORD = "https://zenodo.org/records/22691479/files/{}?download=1"
OUT = DATA / "globi"
RAW = OUT / "interactions.parquet"
PAIRS = OUT / "pairs.parquet"

# Tipo de GloBI -> (tipo de LinNeo, voltear). Voltear pasa "A eatenBy B" a "B eats A", así
# cada relación tiene una sola dirección. Lo que no está aquí se descarta: genéricos y
# simétricos (interactsWith, coOccursWith, adjacentTo...) y vagos (visits, kills, hasHabitat).
TYPES = {
    "eats": ("eats", False), "eatenBy": ("eats", True),
    "preysOn": ("eats", False), "preyedUponBy": ("eats", True),
    "pollinates": ("pollinates", False), "pollinatedBy": ("pollinates", True),
    "visitsFlowersOf": ("visitsFlowersOf", False), "flowersVisitedBy": ("visitsFlowersOf", True),
    "parasiteOf": ("parasiteOf", False), "hasParasite": ("parasiteOf", True),
    "endoparasiteOf": ("parasiteOf", False), "hasEndoparasite": ("parasiteOf", True),
    "ectoparasiteOf": ("parasiteOf", False), "hasEctoparasite": ("parasiteOf", True),
    "parasitoidOf": ("parasiteOf", False), "hasParasitoid": ("parasiteOf", True),
    "rootparasiteOf": ("parasiteOf", False), "hemiparasiteOf": ("parasiteOf", False),
    "pathogenOf": ("pathogenOf", False), "hasPathogen": ("pathogenOf", True),
    "vectorOf": ("vectorOf", False), "hasVector": ("vectorOf", True),
    # "A hasHost B": A vive sobre o dentro de B sin decir si lo daña.
    "hasHost": ("hasHost", False), "hostOf": ("hasHost", True),
    "dispersalVectorOf": ("dispersesSeedsOf", False),
    "hasDispersalVector": ("dispersesSeedsOf", True),
    "epiphyteOf": ("epiphyteOf", False), "hasEpiphyte": ("epiphyteOf", True),
    # Planta "ectomycorrhizalHostOf" hongo: el hongo es micorriza de la planta.
    "ectomycorrhizalHostOf": ("mycorrhizaOf", True),
    "hasEctomycorrhizalHost": ("mycorrhizaOf", False),
    "arbuscularMycorrhizalHostOf": ("mycorrhizaOf", True),
    "hasArbuscularMycorrhizalHost": ("mycorrhizaOf", False),
    "symbiontOf": ("symbiontOf", False), "mutualistOf": ("mutualistOf", False),
}

# Reinos de las taxonomías que alinea GloBI -> reinos del backbone. Uno desconocido queda
# en NULL y se casa por nombre solo si es único en todo el árbol.
KINGDOMS = {
    "Animalia": "Animalia", "Metazoa": "Animalia",
    "Plantae": "Plantae", "Viridiplantae": "Plantae",
    "Fungi": "Fungi", "Chromista": "Chromista", "Protozoa": "Protozoa",
    "Bacteria": "Bacteria", "Archaea": "Archaea", "Viruses": "Viruses",
    # Reinos nuevos de NCBI/ICTV que GloBI ya usa; el backbone de 2023 aún no.
    **dict.fromkeys(["Orthornavirae", "Shotokuvirae", "Bamfordvirae", "Pararnavirae",
                     "Heunggongvirae", "Sangervirae", "Loebvirae", "Trapavirae",
                     "Helvetiavirae", "Riboviria"], "Viruses"),
    **dict.fromkeys(["Pseudomonadati", "Bacillati", "Fusobacteriati", "Thermotogati"],
                    "Bacteria"),
    **dict.fromkeys(["Methanobacteriati", "Thermoproteati", "Nanobdellati",
                     "Promethearchaeati"], "Archaea"),
}

# Conjuntos que guardan la dirección al revés en todas sus filas. bmpo (Cruz et al. 2023,
# parásitos de mamíferos de Brasil) pone al mamífero como `parasiteOf` del parásito: el
# jaguar salía "parásito de" garrapatas y virus. Revisado el 2026-12-02 (13,203 filas).
INVERTED = {"globalbioticinteractions/bmpo"}
# Fuera de esos, hay filas sueltas al revés (trophiCH: aves y mamíferos "parasiteOf" ácaros y
# nematodos). Un cordado no parasita ni enferma a algo que no es cordado: esas se voltean.
# Ave sobre ave (parásitos de nidada como el tordo) queda como viene.
CHORDATE_FLIP = ("parasiteOf", "pathogenOf")
# Un objeto sin filo en GloBI solo se voltea si su reino deja claro que no es vertebrado; sin
# filo ni reino se deja como viene (un ave hospedera sin filo no debe volverse "parásita").
NOT_VERTEBRATE = ("Viruses", "Bacteria", "Archaea", "Fungi", "Protozoa", "Chromista", "Plantae")


def download(name):
    """Baja a OUT/name; si quedó a medias, retoma con Range."""
    dest = OUT / name
    url = RECORD.format(name)
    total = int(requests.head(url, allow_redirects=True, timeout=60).headers["Content-Length"])
    have = dest.stat().st_size if dest.exists() else 0
    if have == total:
        return
    headers = {"Range": f"bytes={have}-"} if have else {}
    with requests.get(url, headers=headers, stream=True, timeout=120) as r:
        r.raise_for_status()
        if have and r.status_code != 206:
            sys.exit(f"{name}: el servidor no aceptó retomar ({r.status_code})")
        with open(dest, "ab" if have else "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    if dest.stat().st_size != total:
        sys.exit(f"{name}: {dest.stat().st_size} de {total} bytes; vuelve a correrlo")


def side(prefix):
    """'nombre|reino' de especie o género; NULL si es otro rango o falta el nombre."""
    name = f"""CASE WHEN coalesce({prefix}TaxonSpeciesName, '') <> '' THEN {prefix}TaxonSpeciesName
                    WHEN {prefix}TaxonRank = 'genus' THEN nullif({prefix}TaxonGenusName, '') END"""
    return f"({name}) || '|' || coalesce(k_{prefix}.kingdom, '')"


def summarize():
    con = duckdb.connect()
    # Pixilate (WSL con 15 GB) corre a la vez Neo4j y la API: tope explícito y sin orden.
    con.execute(f"SET temp_directory = '{(OUT / '.tmp').as_posix()}'")
    con.execute("SET memory_limit = '4GB'")
    con.execute("SET threads = 4")
    con.execute("SET preserve_insertion_order = false")
    con.execute("CREATE TEMP TABLE types(globi VARCHAR, type VARCHAR, flip BOOLEAN)")
    con.executemany("INSERT INTO types VALUES (?, ?, ?)", [(k, *v) for k, v in TYPES.items()])
    con.execute("CREATE TEMP TABLE inverted(dataset VARCHAR)")
    con.executemany("INSERT INTO inverted VALUES (?)", [(d,) for d in INVERTED])
    con.execute("CREATE TEMP TABLE kingdoms(globi VARCHAR, kingdom VARCHAR)")
    con.executemany("INSERT INTO kingdoms VALUES (?, ?)", list(KINGDOMS.items()))
    # Una sola pasada agregada: materializar las 24 M filas antes de agrupar no cabe.
    con.execute(f"""
        COPY (
            SELECT CASE WHEN flip THEN b ELSE a END AS subject, type,
                   CASE WHEN flip THEN a ELSE b END AS object,
                   count(*) AS records, count(DISTINCT ref) AS refs,
                   count(DISTINCT dataset) AS datasets
            FROM (
                SELECT {side('source')} AS a, {side('target')} AS b, t.type,
                       t.flip <> (v.dataset IS NOT NULL
                                  OR (t.type IN {CHORDATE_FLIP}
                                      AND i.sourceTaxonPhylumName = 'Chordata'
                                      AND (i.targetTaxonPhylumName <> 'Chordata'
                                           OR k_target.kingdom IN {NOT_VERTEBRATE})))
                           AS flip,
                       coalesce(nullif(i.referenceDoi, ''), nullif(i.referenceCitation, '')) AS ref,
                       i.sourceNamespace AS dataset
                FROM read_parquet('{RAW.as_posix()}') i
                JOIN types t ON t.globi = i.interactionTypeName
                LEFT JOIN kingdoms k_source ON k_source.globi = i.sourceTaxonKingdomName
                LEFT JOIN kingdoms k_target ON k_target.globi = i.targetTaxonKingdomName
                LEFT JOIN inverted v ON v.dataset = i.sourceNamespace
                WHERE coalesce(i.argumentTypeId, '') NOT ILIKE '%refute%'
            )
            WHERE a IS NOT NULL AND b IS NOT NULL AND a <> b
            GROUP BY ALL
        ) TO '{PAIRS.as_posix()}' (FORMAT parquet, COMPRESSION zstd)
    """)
    for row in con.execute(f"""
            SELECT type, count(*) AS pares, sum(records) AS filas
            FROM read_parquet('{PAIRS.as_posix()}') GROUP BY 1 ORDER BY 2 DESC""").fetchall():
        print(f"  {row[0]}: {row[1]:,} pares de {row[2]:,} filas")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    if "--resumir" not in sys.argv:
        download("interactions.parquet")
        download("datasets.tsv")
    summarize()
    print(f"Escrito en {PAIRS}")


if __name__ == "__main__":
    main()
