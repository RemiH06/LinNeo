"""Etapa 4: exporta v2 a CSV para `neo4j-admin database import full`.

Un archivo por tipo de nodo y de relación, y uno por fuente de textos y medios:
así se puede medir el store con y sin cada fuente eligiendo qué archivos importar.

Cuando la fila de un sinónimo y la del propio taxón caen en el mismo nodo,
gana la del propio taxón (source_key = taxonID).

Los taxones llevan conteos precalculados de sus especies descendientes
(ver aggregates.py), así que los nodos se escriben al final.

    python pipeline/04_export.py
"""
import duckdb

import aggregates
import gbif_extras as gbif
from config import DATA, ENRICHED, IMPORT_DIR, REPO, TAXA, SYNONYMS

# neo4j-admin parte las listas (y las etiquetas) por este carácter; uno que
# ningún nombre trae. El import se corre con --array-delimiter=U+001F.
SEP = chr(31)


def enriched(name):
    return f"read_parquet('{(ENRICHED / f'{name}.parquet').as_posix()}')"


OWN = "(TRY_CAST(source_key AS BIGINT) = taxonID)"


def copy(con, sql, name):
    path = (IMPORT_DIR / f"{name}.csv.gz").as_posix()
    # COPY regresa las filas escritas; releer el CSV falla con textos de varias líneas.
    rows = con.execute(f"COPY ({sql}) TO '{path}' (HEADER, DELIMITER ',', QUOTE '\"', ESCAPE '\"', "
                       "COMPRESSION gzip)").fetchone()[0]
    print(f"{name}: {rows:,}", flush=True)


def clean_list(column):
    """Quita el separador de listas de cada elemento antes de unirlos."""
    return f"array_to_string(list_transform({column}, lambda x: replace(x, chr(31), ' ')), chr(31))"


def taxa(con):
    con.execute(f"""
        CREATE TEMP TABLE names AS
        SELECT taxonID, list(DISTINCT name ORDER BY name) AS synonyms
        FROM (SELECT acceptedID AS taxonID, name FROM read_parquet('{SYNONYMS.as_posix()}'))
        GROUP BY taxonID
    """)
    # Un nombre por (taxón, idioma, nombre sin importar mayúsculas).
    con.execute(f"""
        CREATE TEMP TABLE common AS
        SELECT taxonID, list(name ORDER BY language, name) AS names,
               list(language ORDER BY language, name) AS languages
        FROM (
            SELECT taxonID, name, language FROM (
                SELECT taxonID, common_name AS name, language FROM {enriched('wikidata_names')}
                UNION ALL
                SELECT taxonID, vernacular_name, 'es' FROM {enriched('gbif_vernacular_es')}
            )
            WHERE name <> ''
            QUALIFY row_number() OVER (PARTITION BY taxonID, language, lower(name) ORDER BY name) = 1
        )
        GROUP BY taxonID
    """)
    con.execute("INSERT INTO content SELECT taxonID, 'common' FROM common")
    con.execute(f"""
        CREATE TEMP TABLE conservation AS
        SELECT c.taxonID, c.conservation_overall, c.conservation_overall_code
        FROM {enriched('conservation')} c
        LEFT JOIN {gbif.values(gbif.IUCN)} i(status, code, severity)
               ON c.conservation_overall = i.status
        QUALIFY row_number() OVER (PARTITION BY c.taxonID
                                   ORDER BY {OWN.replace('taxonID', 'c.taxonID')} DESC,
                                            i.severity DESC NULLS LAST) = 1
    """)
    con.execute(f"""
        CREATE TEMP TABLE habit AS
        SELECT taxonID, habit FROM (
            SELECT taxonID, source_key, habit FROM {enriched('powo')}
            UNION ALL
            SELECT taxonID, source_key, habit FROM {enriched('fishbase')}
        )
        WHERE habit <> ''
        QUALIFY row_number() OVER (PARTITION BY taxonID ORDER BY {OWN} DESC, habit) = 1
    """)
    # Genoma de GoaT (S8, RF-02): solo valores directos. Si dos taxids de NCBI caen en el
    # mismo nodo, gana el casado por ID y luego el que trae más campos.
    con.execute(f"""
        CREATE TEMP TABLE genome AS
        SELECT taxonID, split_part(source_key, '|', 1) AS ncbi,
               TRY_CAST(genome_size AS BIGINT) AS genome_size,
               TRY_CAST(chromosome_number AS INTEGER) AS chromosome_number,
               TRY_CAST(haploid_number AS INTEGER) AS haploid_number,
               nullif(assembly_level, '') AS assembly_level,
               TRY_CAST(assembly_span AS BIGINT) AS assembly_span
        FROM {enriched('goat')}
        QUALIFY row_number() OVER (
            PARTITION BY taxonID
            ORDER BY method = 'id' DESC,
                     (genome_size IS NOT NULL)::INT + (chromosome_number IS NOT NULL)::INT
                     + (haploid_number IS NOT NULL)::INT + (assembly_level IS NOT NULL)::INT DESC,
                     ncbi) = 1
    """)
    # Cariotipo (S8, RF-03): un ensamblado por nodo; gana el casado por ID.
    con.execute(f"""
        CREATE TEMP TABLE karyotype AS
        SELECT taxonID, accession, string_split(chromosomes, '|') AS names,
               list_transform(string_split(lengths, '|'), lambda x: x::BIGINT) AS lengths
        FROM {enriched('karyotypes')}
        QUALIFY row_number() OVER (PARTITION BY taxonID ORDER BY method = 'id' DESC, accession) = 1
    """)
    aggregates.build(con, f"read_parquet('{TAXA.as_posix()}')", "content",
                     "(SELECT taxonID, country_key FROM distribution)",
                     "(SELECT taxonID, conservation_overall_code AS code FROM conservation)")
    copy(con, f"""
        SELECT t.taxonID AS ":ID(Taxon)", t.taxonID AS "taxonID:long", t.name,
               t.scientificName AS scientific_name, t.authorship, t.rank, t.status, t.kingdom,
               {clean_list('n.synonyms')} AS "synonyms:string[]",
               {clean_list('c.names')} AS "commonNames:string[]",
               array_to_string(c.languages, chr(31)) AS "commonNamesLanguages:string[]",
               lower(t.name) AS nameLower,
               k.conservation_overall, k.conservation_overall_code, h.habit,
               g.ncbi AS ncbiTaxonID, g.genome_size AS "genomeSize:long",
               g.chromosome_number AS "chromosomeNumber:int",
               g.haploid_number AS "haploidNumber:int", g.assembly_level AS assemblyLevel,
               g.assembly_span AS "assemblySpan:long",
               ky.accession AS karyotypeAccession,
               {clean_list('ky.names')} AS "karyotypeNames:string[]",
               array_to_string(ky.lengths, chr(31)) AS "karyotypeLengths:long[]",
               coalesce(a.speciesCount, 0) AS "speciesCount:long",
               coalesce(a.withImage, 0) AS "withImage:long",
               coalesce(a.withSound, 0) AS "withSound:long",
               coalesce(a.withText, 0) AS "withText:long",
               coalesce(a.withCommonName, 0) AS "withCommonName:long",
               coalesce(a.withContent, 0) AS "withContent:long",
               array_to_string(a.countries, chr(31)) AS "countries:string[]",
               array_to_string(a.iucnCodes, chr(31)) AS "iucnCodes:string[]",
               array_to_string(a.iucnCounts, chr(31)) AS "iucnCounts:long[]",
               'Taxon' || chr(31) || upper(t.rank[1]) || t.rank[2:] AS ":LABEL"
        FROM read_parquet('{TAXA.as_posix()}') t
        LEFT JOIN names n USING (taxonID)
        LEFT JOIN common c USING (taxonID)
        LEFT JOIN conservation k USING (taxonID)
        LEFT JOIN habit h USING (taxonID)
        LEFT JOIN agg a USING (taxonID)
        LEFT JOIN genome g USING (taxonID)
        LEFT JOIN karyotype ky USING (taxonID)
    """, "taxa")
    copy(con, f"""
        SELECT parentID AS ":START_ID(Taxon)", taxonID AS ":END_ID(Taxon)", 'HAS_CHILD' AS ":TYPE"
        FROM read_parquet('{TAXA.as_posix()}') WHERE parentID IS NOT NULL
    """, "rel_has_child")


def texts(con):
    """Description: un archivo de nodos y uno de relaciones por fuente."""
    sources = {
        # Wikipedia: un artículo por (taxón, idioma); gana el casado por ID y luego el propio.
        "wikipedia": f"""
            SELECT taxonID, text, 'summary' AS type, lang, source_name, source_url
            FROM {enriched('wikipedia')}
            QUALIFY row_number() OVER (PARTITION BY taxonID, lang
                                       ORDER BY method = 'id' DESC, {OWN} DESC,
                                                length(text) DESC) = 1""",
        "fishbase": f"""SELECT taxonID, text, 'description', lang, source_name, source_url
                        FROM {enriched('fishbase')} WHERE text <> ''""",
        "gbif_descriptions": f"""SELECT taxonID, text, type, language, source_name, NULL
                                 FROM {enriched('gbif_descriptions')}""",
        "gbif_references": f"""SELECT taxonID, text, 'reference', NULL, source_name, NULL
                               FROM {enriched('gbif_references')}""",
        "gbif_types": f"""SELECT taxonID, text, 'type_specimen', NULL, source_name, NULL
                          FROM {enriched('gbif_types')}""",
    }
    for name, sql in sources.items():
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE d AS
            SELECT '{name}:' || row_number() OVER () AS id, * FROM (
                SELECT * FROM ({sql}) s(taxonID, text, type, lang, source_name, source_url)
                QUALIFY row_number() OVER (PARTITION BY taxonID, text ORDER BY type) = 1
            )
        """)
        con.execute("""INSERT INTO content SELECT DISTINCT taxonID, 'text' FROM d
                       WHERE type NOT IN ('reference', 'type_specimen')""")
        copy(con, """SELECT id AS ":ID(Description)", text, type, lang, source_name, source_url,
                     'Description' AS ":LABEL" FROM d""", f"description_{name}")
        copy(con, """SELECT taxonID AS ":START_ID(Taxon)", id AS ":END_ID(Description)",
                     'HAS_DESCRIPTION' AS ":TYPE" FROM d""", f"rel_description_{name}")


# URL directa de Commons a partir de una de Special:FilePath (ver media()).
_FP_NAME = "replace(url_decode(regexp_extract({col}, 'Special:FilePath/([^?#]+)', 1)), ' ', '_')"
_FP_CANON = f"(upper(left({_FP_NAME}, 1)) || substr({_FP_NAME}, 2))"
COMMONS_DIRECT = ("('https://upload.wikimedia.org/wikipedia/commons/' || left(md5(" + _FP_CANON + "), 1) || '/' "
                  "|| left(md5(" + _FP_CANON + "), 2) || '/' || url_encode(" + _FP_CANON + "))")


def media(con):
    # Un CSV de xeno-canto anterior a 7.2 no trae crédito ni sonograma: van en NULL y el
    # reproductor muestra barra simple y "Autor en la fuente" hasta re-correr el fetcher.
    xc_cols = {r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {enriched('xeno_canto')}").fetchall()}
    xc = lambda c: c if c in xc_cols else "NULL"
    sources = {
        "wikimedia": f"""SELECT taxonID, url, media_type, NULL, NULL, license, source_name,
                         source_url, NULL, NULL FROM {enriched('wikimedia')}""",
        "gbif_images": f"""SELECT taxonID, url, 'image', title, creator, license, source_name,
                           NULL, NULL, NULL FROM {enriched('gbif_images')}""",
        # preview: sonograma de xeno-canto; duration: "m:ss".
        "xeno_canto": f"""SELECT taxonID, url, media_type, {xc('title')}, {xc('creator')}, license,
                          source_name, source_url, {xc('preview')}, {xc('duration')}
                          FROM {enriched('xeno_canto')}""",
    }
    for name, sql in sources.items():
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE m AS
            SELECT '{name}:' || row_number() OVER () AS id, * FROM (
                SELECT * FROM ({sql})
                     s(taxonID, url, media_type, title, creator, license, source_name, source_url,
                   preview, duration)
                QUALIFY row_number() OVER (PARTITION BY taxonID, url ORDER BY source_name) = 1
            )
        """)
        # Special:FilePath (así llegan varias imágenes del backbone) a la URL directa de Commons:
        # la ruta es el MD5 del nombre canónico (guiones bajos, primera letra mayúscula). Así
        # pasan por la caché de miniaturas de Bakery (ops/miniaturas.conf) como las demás.
        con.execute(f"""
            UPDATE m SET url = {COMMONS_DIRECT.format(col='url')}
            WHERE url SIMILAR TO 'https?://commons[.]wikimedia[.]org/wiki/Special:FilePath/.+'
        """)
        con.execute("INSERT INTO content SELECT DISTINCT taxonID, media_type FROM m")
        copy(con, """SELECT id AS ":ID(Media)", url, media_type, title, creator, license,
                     source_name, source_url, preview, duration, 'Media' AS ":LABEL" FROM m""",
             f"media_{name}")
        copy(con, """SELECT taxonID AS ":START_ID(Taxon)", id AS ":END_ID(Media)",
                     'HAS_MEDIA' AS ":TYPE" FROM m""", f"rel_media_{name}")


def geography(con):
    """País por especie (RF-09): solo donde GBIF tiene registros, con su desglose.

    WCVP no crea países: anota nativa/introducida en plantas donde ya hay registros.
    Si dos filas de WCVP caen en el mismo nodo (un sinónimo y su aceptado), gana nativa.
    """
    mapping = (REPO / "pipeline" / "country_continent.csv").as_posix()
    con.execute(f"""
        CREATE TEMP TABLE distribution AS
        SELECT o.taxonID, o.country_key, sum(o.records) AS records,
               sum(o.observations) AS observations, sum(o.specimens) AS specimens,
               sum(o.inaturalist) AS inaturalist, sum(o.ebird) AS ebird,
               coalesce(any_value(w.status), '') AS status
        FROM {enriched('occurrences')} o
        LEFT JOIN (SELECT taxonID, country_key,
                          CASE WHEN bool_or(status = 'native') THEN 'native' ELSE 'introduced' END
                              AS status
                   FROM {enriched('wcvp')} GROUP BY ALL) w USING (taxonID, country_key)
        WHERE o.country_key <> 'ZZ'   -- "región desconocida" de GBIF: registros sin país
        GROUP BY o.taxonID, o.country_key
    """)
    # Especies por reino en cada país, de más a menos: la lámina de país las lee del nodo
    # (contarlas en vivo recorre hasta 275 mil FOUND_IN, 0.3 s en EE. UU.).
    con.execute(f"""
        CREATE TEMP TABLE countries AS
        SELECT c.country_key, coalesce(m.continent, 'Unknown') AS continent,
               k.kingdoms, k.kingdom_counts   -- NULL (sin propiedad) si no hay especies
        FROM (SELECT DISTINCT country_key FROM distribution) c
        LEFT JOIN (SELECT country_key, list(kingdom ORDER BY n DESC, kingdom) AS kingdoms,
                          list(n ORDER BY n DESC, kingdom) AS kingdom_counts
                   FROM (SELECT d.country_key, t.kingdom, count(*) AS n
                         FROM distribution d JOIN read_parquet('{TAXA.as_posix()}') t USING (taxonID)
                         WHERE t.rank = 'species' GROUP BY ALL)
                   GROUP BY country_key) k USING (country_key)
        LEFT JOIN read_csv('{mapping}', header=true) m USING (country_key)
    """)
    copy(con, f"""SELECT country_key AS ":ID(Country)", country_key AS key, country_key AS name,
                  {clean_list('kingdoms')} AS "kingdoms:string[]",
                  array_to_string(kingdom_counts, chr(31)) AS "kingdomCounts:long[]",
                  'Country' AS ":LABEL" FROM countries""", "countries")
    copy(con, """SELECT DISTINCT continent AS ":ID(Continent)", continent AS name,
                 'Continent' AS ":LABEL" FROM countries""", "continents")
    copy(con, """SELECT country_key AS ":START_ID(Country)", continent AS ":END_ID(Continent)",
                 'PART_OF' AS ":TYPE" FROM countries""", "rel_part_of")
    copy(con, """SELECT taxonID AS ":START_ID(Taxon)", country_key AS ":END_ID(Country)",
                 records AS "records:long", observations AS "observations:long",
                 specimens AS "specimens:long", inaturalist AS "inaturalist:long",
                 ebird AS "ebird:long", status, 'FOUND_IN' AS ":TYPE" FROM distribution""",
         "rel_found_in")


def interactions(con):
    """Interacciones de GloBI (S8, RF-04) entre especies y géneros del árbol.

    Ambos lados se casan por nombre y reino en 03_enrich (globi_names). Si varios pares de
    GloBI caen en la misma arista (un sinónimo y su aceptado), se suman sus conteos;
    `refs` y `datasets` quedan como cota superior (no se sabe si se repiten entre pares).
    """
    con.execute(f"""
        CREATE TEMP TABLE globi_nodes AS
        SELECT g.source_key AS key, g.taxonID
        FROM {enriched('globi_names')} g
        JOIN read_parquet('{TAXA.as_posix()}') t USING (taxonID)
        WHERE t.rank IN ('species', 'genus')
    """)
    # Un vertebrado no parasita ni enferma a un microbio, hongo o planta. El fetcher voltea las
    # filas al revés que GloBI deja reconocer por su filo; las que llegan sin filo (tejón
    # "pathogenOf" E. coli, un gobio "pathogenOf" la cebolla) no tienen dirección segura: fuera.
    con.execute(f"""
        CREATE TEMP TABLE chordata AS
        WITH RECURSIVE c(taxonID) AS (
            SELECT taxonID FROM read_parquet('{TAXA.as_posix()}')
            WHERE rank = 'phylum' AND name = 'Chordata'
            UNION ALL
            SELECT t.taxonID FROM read_parquet('{TAXA.as_posix()}') t JOIN c ON t.parentID = c.taxonID
        ) SELECT taxonID FROM c
    """)
    con.execute(f"""
        CREATE TEMP TABLE globi_edges AS
        WITH e AS (
            SELECT ns.taxonID AS s, no.taxonID AS o, p.type,
                   sum(p.records) AS records, sum(p.refs) AS refs, sum(p.datasets) AS datasets
            FROM read_parquet('{(DATA / 'globi' / 'pairs.parquet').as_posix()}') p
            JOIN globi_nodes ns ON ns.key = p.subject
            JOIN globi_nodes no ON no.key = p.object
            WHERE ns.taxonID <> no.taxonID
            GROUP BY ns.taxonID, no.taxonID, p.type
        )
        SELECT * FROM e WHERE NOT ({WRONG_WAY_PARASITE})
    """)
    copy(con, """
        SELECT s AS ":START_ID(Taxon)", o AS ":END_ID(Taxon)", type, records AS "records:long",
               refs AS "refs:long", datasets AS "datasets:long", 'globi' AS source,
               'INTERACTS' AS ":TYPE"
        FROM globi_edges
    """, "rel_interacts_globi")
    interactions_llm(con)


# Un vertebrado no parasita ni enferma a un microbio, hongo o planta (columnas s, o y type).
WRONG_WAY_PARASITE = f"""type IN ('parasiteOf', 'pathogenOf')
    AND s IN (SELECT taxonID FROM chordata) AND o NOT IN (SELECT taxonID FROM chordata)
    AND o IN (SELECT taxonID FROM read_parquet('{TAXA.as_posix()}')
              WHERE kingdom IN ('Viruses', 'Bacteria', 'Archaea', 'Fungi', 'Protozoa',
                                'Chromista', 'Plantae'))"""


def interactions_llm(con):
    """Interacciones extraídas por el LLM de Wikipedia en inglés (S9, RF-06; 93.5 % de precisión
    en 139 tríos etiquetados, 90.4 % en los publicables).

    Cada extremo se casa por nombre: la especie del texto, o un nombre de especie o género sin
    homónimos, o un sinónimo sin homónimos cuyo aceptado es nodo (lo mismo que midió
    `extract_sample.py medir`). Lo que GloBI ya trae no se repite, y `hasHost` cede ante
    `parasiteOf` en el mismo par. `records` = textos que lo dicen; `quote` = una de sus citas.
    """
    lote = DATA / "llm" / "lote-principal-v2.jsonl"
    if not lote.exists():
        print("sin extracción del LLM: no hay rel_interacts_llm")
        return
    con.execute(f"""
        CREATE TEMP TABLE llm_names AS
        WITH nodes AS (
            SELECT lower(name) AS name, any_value(taxonID) AS taxonID
            FROM read_parquet('{TAXA.as_posix()}') WHERE rank IN ('species', 'genus')
            GROUP BY lower(name) HAVING count(*) = 1
        ), syn AS (
            SELECT lower(y.name) AS name, any_value(y.acceptedID) AS taxonID
            FROM read_parquet('{SYNONYMS.as_posix()}') y
            JOIN read_parquet('{TAXA.as_posix()}') t ON t.taxonID = y.acceptedID
            WHERE t.rank IN ('species', 'genus')
            GROUP BY lower(y.name) HAVING count(DISTINCT y.acceptedID) = 1
        )
        SELECT * FROM nodes
        UNION ALL SELECT * FROM syn WHERE name NOT IN (SELECT name FROM nodes)
    """)
    con.execute(f"""
        CREATE TEMP TABLE llm_edges AS
        WITH trios AS (
            SELECT l.taxonID AS page, lower(l.name) AS page_name,
                   lower(trim(x.subject)) AS subj, x.type, lower(trim(x.object)) AS obj, x.quote
            FROM (SELECT taxonID, name, unnest(interactions) AS x
                  FROM read_json('{lote.as_posix()}', format = 'newline_delimited',
                                 columns = {{taxonID: 'BIGINT', name: 'VARCHAR',
                                            interactions: 'STRUCT(subject VARCHAR, type VARCHAR,
                                                          object VARCHAR, quote VARCHAR)[]'}})) l
        ), resolved AS (
            SELECT t.page, t.type, t.quote,
                   CASE WHEN t.subj = t.page_name THEN t.page ELSE ns.taxonID END AS s,
                   CASE WHEN t.obj = t.page_name THEN t.page ELSE no.taxonID END AS o
            FROM trios t
            LEFT JOIN llm_names ns ON ns.name = t.subj
            LEFT JOIN llm_names no ON no.name = t.obj
        )
        SELECT s, o, type, count(DISTINCT page) AS records,
               replace(min(quote), chr(10), ' ') AS quote
        FROM resolved
        WHERE s IS NOT NULL AND o IS NOT NULL AND s <> o
        GROUP BY s, o, type
    """)
    copy(con, f"""
        SELECT s AS ":START_ID(Taxon)", o AS ":END_ID(Taxon)", type, records AS "records:long",
               'llm' AS source, 'principal (prompt v2)' AS model, quote, 'INTERACTS' AS ":TYPE"
        FROM llm_edges e
        WHERE NOT ({WRONG_WAY_PARASITE})
          AND NOT EXISTS (SELECT 1 FROM globi_edges g WHERE g.s = e.s AND g.o = e.o
                          AND g.type = e.type)
          AND NOT (type = 'hasHost' AND EXISTS (SELECT 1 FROM llm_edges p WHERE p.s = e.s
                   AND p.o = e.o AND p.type = 'parasiteOf'))
    """, "rel_interacts_llm")


def main():
    IMPORT_DIR.mkdir(parents=True, exist_ok=True)
    for old in IMPORT_DIR.glob("*.csv.gz"):
        old.unlink()
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{(IMPORT_DIR / '.tmp').as_posix()}'")
    # Qué taxones tienen cada tipo de contenido (image, sound, text, common).
    con.execute("CREATE TEMP TABLE content(taxonID BIGINT, kind VARCHAR)")
    texts(con)
    media(con)
    geography(con)
    interactions(con)
    taxa(con)
    print(f"Escrito en {IMPORT_DIR}")


if __name__ == "__main__":
    main()
