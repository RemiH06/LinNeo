"""Etapa 5: valida el grafo ya cargado en Neo4j contra el árbol de v2.

Repite en Cypher los invariantes que 01_backbone revisó sobre el parquet:
si el import perdió o duplicó algo, aquí se nota.

    python pipeline/05_check_graph.py
"""
import sys

import duckdb
from neo4j import GraphDatabase

from config import IMPORT_DIR, TAXA

URI = "bolt://localhost:7687"


def main():
    expected = dict(duckdb.sql(
        f"SELECT rank, count(*) FROM read_parquet('{TAXA.as_posix()}') GROUP BY rank").fetchall())
    found_in = duckdb.sql(
        f"SELECT count(*) FROM read_csv('{(IMPORT_DIR / 'rel_found_in.csv.gz').as_posix()}')"
    ).fetchall()[0][0]
    total = sum(expected.values())

    checks = {
        "nodos con más de un padre": ("MATCH (t:Taxon) WHERE count{(t)<-[:HAS_CHILD]-()} > 1 "
                                      "RETURN count(t)", 0),
        "nodos sin padre que no son Biota": ("MATCH (t:Taxon) WHERE NOT t:Biota "
                                             "AND NOT ()-[:HAS_CHILD]->(t) RETURN count(t)", 0),
        "HAS_CHILD": ("MATCH ()-[r:HAS_CHILD]->() RETURN count(r)", total - 1),
        "alcanzables desde Biota": ("MATCH (:Biota)-[:HAS_CHILD*]->(t) RETURN count(t)", total - 1),
        "FOUND_IN": ("MATCH ()-[r:FOUND_IN]->() RETURN count(r)", found_in),
        "Cepolidae en Mollusca y en Chordata": (
            "MATCH (p:Phylum)-[:HAS_CHILD*]->(f:Family {name: 'Cepolidae'}) "
            "RETURN count(DISTINCT p.name) + count(DISTINCT f)", 4),
    }
    # Distribución (RF-09): especies conocidas con países plausibles. Porcentajes de registros
    # redondeados, para que no dependan de la descarga exacta.
    share = ("MATCH (:Taxon {{taxonID: {key}}})-[f:FOUND_IN]->()-[:PART_OF]->(c) "
             "RETURN toInteger(100.0 * sum(CASE WHEN c.name IN {where} THEN f.records ELSE 0 END)"
             " / sum(f.records) >= {pct})")
    checks.update({
        "jaguar en MX y BR": ("MATCH (:Taxon {taxonID: 5219426})-[:FOUND_IN]->(c) "
                              "WHERE c.key IN ['MX', 'BR'] RETURN count(c)", 2),
        "jaguar: 99 % de registros en América": (
            share.format(key=5219426, where="['North America', 'South America']", pct=99), True),
        "petirrojo: 95 % en Europa, Asia y África": (
            share.format(key=2492462, where="['Europe', 'Asia', 'Africa']", pct=95), True),
        "roble: nativo en DE, introducido en US": (
            "MATCH (:Taxon {taxonID: 2878688})-[f:FOUND_IN]->(c) WHERE c.key IN ['DE', 'US'] "
            "RETURN collect(c.key + ':' + f.status) = ['DE:native', 'US:introduced'] OR "
            "collect(c.key + ':' + f.status) = ['US:introduced', 'DE:native']", True),
        "ningún FOUND_IN sin registros": ("MATCH ()-[f:FOUND_IN]->() WHERE NOT f.records > 0 "
                                          "RETURN count(f)", 0),
    })
    # S8: interacciones de GloBI y genoma de GoaT. Abeja 1341976, humano 2436436,
    # Arabidopsis 3052436 (taxonID del backbone).
    # GloBI y, si ya se exportó, lo extraído por el LLM (S9).
    interacts = sum(
        duckdb.sql(f"SELECT count(*) FROM read_csv('{f.as_posix()}')").fetchall()[0][0]
        for f in (IMPORT_DIR / "rel_interacts_globi.csv.gz", IMPORT_DIR / "rel_interacts_llm.csv.gz")
        if f.exists())
    checks.update({
        "INTERACTS": ("MATCH ()-[r:INTERACTS]->() RETURN count(r)", interacts),
        "jaguar come a alguna especie": (
            "MATCH (:Taxon {taxonID: 5219426})-[:INTERACTS {type: 'eats'}]->(:Species) "
            "RETURN count(*) > 0", True),
        "abeja poliniza alguna planta": (
            "MATCH (:Taxon {taxonID: 1341976})-[:INTERACTS {type: 'pollinates'}]->(p) "
            "WHERE p.kingdom = 'Plantae' RETURN count(*) > 0", True),
        "toda arista del LLM trae su cita": (
            "MATCH ()-[r:INTERACTS {source: 'llm'}]->() WHERE r.quote IS NULL OR r.quote = '' "
            "RETURN count(r)", 0),
        "ninguna interacción consigo misma": (
            "MATCH (t)-[r:INTERACTS]->(t) RETURN count(r)", 0),
        "humano 2n = 46": ("MATCH (t:Taxon {taxonID: 2436436}) RETURN t.chromosomeNumber", 46),
        "Arabidopsis 2n = 10": ("MATCH (t:Taxon {taxonID: 3052436}) RETURN t.chromosomeNumber", 10),
        "jaguar 2n = 38": ("MATCH (t:Taxon {taxonID: 5219426}) RETURN t.chromosomeNumber", 38),
        "cariotipo humano: 22 autosomas, X y Y": (
            "MATCH (t:Taxon {taxonID: 2436436}) RETURN size(t.karyotypeNames)", 24),
        "ningún vertebrado parásito de un microbio, hongo o planta": (
            "MATCH (a:Taxon)-[r:INTERACTS]->(b:Taxon) WHERE r.type IN ['parasiteOf', 'pathogenOf'] "
            "AND EXISTS { (a)<-[:HAS_CHILD*]-(:Phylum {name: 'Chordata'}) } "
            "AND NOT EXISTS { (b)<-[:HAS_CHILD*]-(:Phylum {name: 'Chordata'}) } "
            "AND b.kingdom IN ['Viruses', 'Bacteria', 'Archaea', 'Fungi', 'Protozoa', 'Chromista', "
            "'Plantae'] RETURN count(r)", 0),
    })
    # Los conteos precalculados de Biota cubren todas las especies (aggregates.py).
    checks["speciesCount de Biota"] = ("MATCH (b:Biota) RETURN b.speciesCount",
                                       expected["species"])
    for rank, n in expected.items():
        label = rank[0].upper() + rank[1:]
        checks[f"nodos {label}"] = (f"MATCH (t:{label}) RETURN count(t)", n)

    failures = []
    with GraphDatabase.driver(URI, auth=None) as driver:
        for label, (query, want) in checks.items():
            got = driver.execute_query(query).records[0][0]
            status = "OK" if got == want else "FALLA"
            print(f"{status:5} {label}: {got!s} (esperado {want!s})", flush=True)
            if got != want:
                failures.append(label)
        for label in ("Description", "Media", "Country", "Continent"):
            n = driver.execute_query(f"MATCH (n:{label}) RETURN count(n)").records[0][0]
            print(f"      {label}: {n:,}")
    if failures:
        sys.exit(f"Fallaron: {', '.join(failures)}")
    print("Grafo OK")


if __name__ == "__main__":
    main()
