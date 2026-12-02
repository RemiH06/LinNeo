"""Etapa 3: re-casa lo ya descargado contra el árbol por taxonID, sin volver a bajar nada.

Por cada fuente escribe v2/enriched/<fuente>.parquet con taxonID y método de
casado, y deja todo lo descartado en v2/rejects.parquet con su razón.

    python pipeline/03_enrich.py
"""
import sys

import duckdb

import gbif_extras as gbif
from config import DATA, ENRICHED, OUT, REJECTS, TAXA, WIKIDATA_DIR
from match import load_index, match_taxon


def csv(path):
    return (f"read_csv('{(DATA / path).as_posix()}', header=true, all_varchar=true, delim=',', "
            "quote='\"', escape='\"', max_line_size=30000000)")


def wcvp(name):
    return (f"read_csv('{(DATA / 'wcvp' / name).as_posix()}', delim='|', header=true, quote='', "
            "escape='', all_varchar=true)")


# WCVP (fetchers/wcvp_fetcher.py) por especie y país: nativa si lo es en alguna región TDWG
# del país, si no introducida. Las infraespecies suben a su especie (género + epíteto); sin
# híbridos, extintas ni dudosas. La llave es el nombre: se casa por nombre dentro de Plantae.
WCVP = f"""(
    SELECT n.species_name AS species_key, m.iso AS country_key,
           CASE WHEN min(d.introduced) = '0' THEN 'native' ELSE 'introduced' END AS status
    FROM {wcvp('wcvp_distribution.csv')} d
    JOIN (SELECT plant_name_id, genus || ' ' || species AS species_name
          FROM {wcvp('wcvp_names.csv')}
          WHERE taxon_status = 'Accepted' AND coalesce(species, '') <> ''
            AND coalesce(genus_hybrid, '') = '' AND coalesce(species_hybrid, '') = '') n
         USING (plant_name_id)
    JOIN read_csv('{(DATA / 'wcvp' / 'wgsrpd_l3_iso.csv').as_posix()}', header=true,
                  all_varchar=true) m ON m.l3 = d.area_code_l3
    WHERE d.extinct = '0' AND d.location_doubtful = '0'
    GROUP BY 1, 2
)"""


# GloBI (fetchers/globi_fetcher.py): los nombres "nombre|reino" de ambos lados de las
# interacciones; 04_export une los pares con lo casado aquí.
GLOBI_NAMES = f"""(
    SELECT DISTINCT unnest([subject, object]) AS species_key
    FROM read_parquet('{(DATA / 'globi' / 'pairs.parquet').as_posix()}')
)"""


# GoaT (fetchers/goat_fetcher.py): genoma por especie con llave "taxid de NCBI|nombre". Se casa
# por Wikidata (P685 -> P846) y, si no, por nombre (sin reino: GoaT no lo da, así que el
# nombre debe ser único en el árbol).
GOAT = f"""(
    SELECT ncbi || '|' || name AS species_key, *
    -- Comillas explícitas: las primeras miles de filas no traen y DuckDB no las detecta.
    FROM read_csv('{(DATA / 'goat' / 'genomes.csv').as_posix()}', header=true, all_varchar=true,
                  delim=',', quote='"', escape='"')
)"""


# NCBI Datasets (fetchers/ncbi_karyotype_fetcher.py): largo de cada cromosoma del ensamblado
# de referencia, misma llave y ruta que GoaT.
KARYOTYPES = f"""(
    SELECT ncbi || '|' || name AS species_key, *
    FROM read_csv('{(DATA / 'ncbi' / 'karyotypes.csv').as_posix()}', header=true,
                  all_varchar=true, delim=',', quote='"', escape='"')
)"""


# route: wiki_url (título en source_url), wiki_name (título = nombre de la llave),
# wikidata (item), name (nombre de la llave vieja de GBIF, con contexto de reino),
# sciname (la llave es el nombre científico), name_kingdom (la llave es "nombre|reino"),
# ncbi (la llave es "taxid de NCBI|nombre"),
# id (la llave ya es de GBIF).
SOURCES = [
    ("wikipedia", csv("descriptions/wikipedia_descriptions.csv"), "wiki_url", None),
    ("wikimedia", csv("images/wikimedia_images.csv"), "wiki_name", None),
    ("wikidata_names", csv("wikidata/wikidata_common_names.csv"), "wikidata", None),
    ("powo", csv("powo/powo_plants.csv"), "name", "Plantae"),
    ("fishbase", csv("fishbase/fishbase_fish.csv"), "name", "Animalia"),
    ("xeno_canto", csv("xeno_canto/xeno_canto_sounds.csv"), "name", "Animalia"),
    ("gbif_descriptions", gbif.DESCRIPTIONS, "id", None),
    ("gbif_images", gbif.IMAGES, "id", None),
    ("gbif_references", gbif.REFERENCES, "id", None),
    ("gbif_types", gbif.TYPES, "id", None),
    ("gbif_vernacular_es", gbif.VERNACULAR_ES, "id", None),
    ("conservation", gbif.CONSERVATION, "id", None),
    ("occurrences", gbif.OCCURRENCES, "name_kingdom", None),
    ("wcvp", WCVP, "sciname", "Plantae"),
    ("globi_names", GLOBI_NAMES, "name_kingdom", None),
    ("goat", GOAT, "ncbi", None),
    ("karyotypes", KARYOTYPES, "ncbi", None),
]


def load_wikidata(con):
    # P846 admite "valor desconocido"; TRY_CAST lo deja en NULL.
    gbif = """TRY_CAST(trim(gbif, '"') AS BIGINT)"""
    item = "regexp_extract(item, 'entity/(Q[0-9]+)>', 1)"
    con.execute(f"""
        CREATE TEMP TABLE wd_gbif AS
        SELECT {item} AS item, {gbif} AS gbif
        FROM read_csv('{(WIKIDATA_DIR / "gbif_ids.tsv").as_posix()}', delim='\t', header=true,
                      quote='', escape='', names=['item', 'gbif'], all_varchar=true)
    """)
    con.execute(f"""
        CREATE TEMP TABLE wd_ncbi AS
        SELECT DISTINCT trim(ncbi, '"') AS ncbi, {gbif} AS gbif
        FROM read_csv('{(WIKIDATA_DIR / "gbif_ncbi.tsv").as_posix()}', delim='\t', header=true,
                      quote='', escape='', names=['gbif', 'ncbi'], all_varchar=true)
    """)
    con.execute("CREATE TEMP TABLE wd_title(lang VARCHAR, title VARCHAR, gbif BIGINT)")
    for lang in ("en", "es"):
        con.execute(f"""
            INSERT INTO wd_title
            SELECT '{lang}', url_decode(regexp_extract(title, '/wiki/(.*)>', 1)), {gbif}
            FROM read_csv('{(WIKIDATA_DIR / f"gbif_{lang}.tsv").as_posix()}', delim='\t',
                          header=true, quote='', escape='', names=['item', 'gbif', 'title'],
                          all_varchar=true)
        """)


def qkey_of(route):
    """Una consulta por qkey: lo que define a qué taxón pertenece la fila."""
    return {
        "wiki_url": "src.source_url",
        "wikidata": "src.species_key || '|' || src.wikidata_id",
    }.get(route, "src.species_key")


def build_queries(con, source, route, kingdom):
    keys = f"""SELECT DISTINCT {qkey_of(route)} AS qkey, TRY_CAST(src.species_key AS BIGINT) AS k
               {", src.lang, src.source_url" if route == "wiki_url" else ""}
               {", src.wikidata_id" if route == "wikidata" else ""}
               FROM {source} src"""
    # Reino vacío (GloBI sin reino reconocido) = sin contexto: casa solo si el nombre es único.
    context = ("nullif(split_part(s.qkey, '|', 2), '')" if route == "name_kingdom"
               else f"'{kingdom}'" if kingdom else "NULL")
    gbif = {
        "wiki_url": ("w.gbif", """LEFT JOIN wd_title w ON w.lang = s.lang
                     AND w.title = url_decode(regexp_extract(s.source_url, '/wiki/(.*)$', 1))"""),
        "wiki_name": ("w.gbif", "LEFT JOIN wd_title w ON w.title = replace(b.name, ' ', '_')"),
        "wikidata": ("w.gbif", "LEFT JOIN wd_gbif w ON w.item = s.wikidata_id"),
        "name": ("NULL::BIGINT", ""),
        "sciname": ("NULL::BIGINT", ""),
        "ncbi": ("w.gbif", "LEFT JOIN wd_ncbi w ON w.ncbi = split_part(s.qkey, '|', 1)"),
        "name_kingdom": ("NULL::BIGINT", ""),
        "id": ("s.k", ""),
    }[route]
    name = {"id": "NULL::VARCHAR", "sciname": "s.qkey",
            "name_kingdom": "split_part(s.qkey, '|', 1)",
            "ncbi": "split_part(s.qkey, '|', 2)"}.get(route, "b.name")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE q AS
        SELECT s.qkey, {gbif[0]} AS gbif, {name} AS name, {context}::VARCHAR AS kingdom
        FROM ({keys}) s
        LEFT JOIN backbone b ON s.k = b.id
        {gbif[1]}
    """)


def main():
    ENRICHED.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{(OUT / '.tmp').as_posix()}'")
    load_index(con)
    load_wikidata(con)
    gbif.register(con)
    con.execute("""CREATE TEMP TABLE rejects(source VARCHAR, qkey VARCHAR, name VARCHAR,
                   reason VARCHAR)""")

    for name, relation, route, kingdom in SOURCES:
        # Se materializa una vez: se lee dos veces (llaves y salida) y limpiar texto cuesta.
        con.execute(f"CREATE OR REPLACE TEMP TABLE source AS SELECT * FROM {relation}")
        source = "source"
        build_queries(con, source, route, kingdom)
        match_taxon(con, "q")
        con.execute(f"INSERT INTO rejects SELECT '{name}', qkey, name, reason FROM unmatched")
        con.execute(f"""
            COPY (SELECT m.taxonID, m.method, src.species_key AS source_key,
                         src.* EXCLUDE (species_key)
                  FROM {source} src JOIN matched m ON {qkey_of(route)} = m.qkey)
            TO '{(ENRICHED / f"{name}.parquet").as_posix()}' (FORMAT parquet, COMPRESSION zstd)
        """)
        methods = con.execute("SELECT method, count(*) FROM matched GROUP BY 1 ORDER BY 2 DESC").fetchall()
        reasons = con.execute("SELECT reason, count(*) FROM unmatched GROUP BY 1 ORDER BY 2 DESC").fetchall()
        print(f"{name}: casados {dict(methods)}; descartados {dict(reasons)}", flush=True)
        con.execute("DROP TABLE source")

    con.execute(f"COPY rejects TO '{REJECTS.as_posix()}' (FORMAT parquet, COMPRESSION zstd)")
    strays = con.execute(f"""
        SELECT count(*) FROM read_parquet('{(ENRICHED / "*.parquet").as_posix()}') e
        ANTI JOIN read_parquet('{TAXA.as_posix()}') t ON e.taxonID = t.taxonID
    """).fetchone()[0]
    if strays:
        sys.exit(f"{strays} filas apuntan a un taxonID que no es nodo")
    print(f"Escrito en {ENRICHED}")


if __name__ == "__main__":
    main()
