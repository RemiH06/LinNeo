"""Tests de endpoints contra un grafo fixture en el Neo4j desechable de ops/compose.yml.

    cd ops && docker compose --profile test up -d neo4j-test
    cd backend && python -m unittest discover -s tests

Borran todo en TEST_NEO4J_URI (por defecto bolt://localhost:7688, nunca el de la
app). Si ese Neo4j no responde, se saltan.
"""

import asyncio
import logging
import os
import sys
import unittest
from pathlib import Path

from neo4j import GraphDatabase

TEST_URI = os.getenv("TEST_NEO4J_URI", "bolt://localhost:7688")
os.environ["NEO4J_URI"] = TEST_URI  # antes de importar la app: gana sobre el .env
os.environ["NEO4J_PASSWORD"] = ""
os.environ["NEO4J_DATABASE"] = "neo4j"
os.environ["LINNEO_ENV"] = "dev"  # sin ella la API se comporta como producción
os.environ["LINNEO_RATE_BURST"] = "100000"  # la suite entera no debe chocar con el límite
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
# El fixture omite propiedades opcionales; Neo4j avisa de cada una.
logging.getLogger("neo4j").setLevel(logging.ERROR)

from fastapi.testclient import TestClient  # noqa: E402

from app import main  # noqa: E402
from app.main import app  # noqa: E402

SCHEMA = (Path(__file__).resolve().parents[2] / "ops" / "schema.cypher").read_text(encoding="utf-8")

# (taxonID, padre, rango, nombre, reino)
TREE = [
    (-1, None, "biota", "Biota", None),
    (-2, -1, "domain", "Eukaryota", None),
    (1, -2, "kingdom", "Animalia", "Animalia"),
    (44, 1, "phylum", "Chordata", "Animalia"),
    (359, 44, "class", "Mammalia", "Animalia"),
    (732, 359, "order", "Carnivora", "Animalia"),
    (9703, 732, "family", "Felidae", "Animalia"),
    (2435194, 9703, "genus", "Panthera", "Animalia"),
    (5219426, 2435194, "species", "Panthera onca", "Animalia"),
    (5219404, 2435194, "species", "Panthera leo", "Animalia"),
    (50, 44, "genus", "Jaguaria", "Animalia"),  # salto de rango: género bajo el filo
    (51, 50, "species", "Jaguaria minor", "Animalia"),
    (6, -2, "kingdom", "Plantae", "Plantae"),
    (2877951, 6, "genus", "Quercus", "Plantae"),
    (2878688, 2877951, "species", "Quercus robur", "Plantae"),
]
ONCA, LEO, MINOR, ROBUR = 5219426, 5219404, 51, 2878688
SPECIES = {
    ONCA: {"commonNames": ["Jaguar", "jaguar", "yaguar", "onça-pintada"],
           "commonNamesLanguages": ["de", "en", "es", "pt"], "iucn": "NT",
           "synonyms": ["Felis onca"],
           "images": 2, "sounds": 1, "texts": ["summary", "reference"],
           "countries": {"MX": 6616, "BR": 97445}},
    LEO: {"commonNames": ["lion", "león"], "commonNamesLanguages": ["en", "es"], "iucn": "VU",
          "images": 1, "sounds": 0, "texts": ["summary"], "countries": {"KE": 120}},
    MINOR: {"commonNames": [], "commonNamesLanguages": [], "iucn": None,
            "images": 0, "sounds": 0, "texts": ["reference"], "countries": {}},
    ROBUR: {"commonNames": ["pedunculate oak"], "commonNamesLanguages": ["en"], "iucn": "LC",
            "images": 0, "sounds": 0, "texts": ["description"], "countries": {"FR": 3}},
}
CONTINENT = {"MX": "North America", "BR": "South America", "KE": "Africa", "FR": "Europe"}
# (sujeto, tipo, objeto, registros), como las escribe 04_export (una dirección por tipo).
INTERACTIONS = [
    (ONCA, "eats", MINOR, 2), (ONCA, "eats", 50, 9), (LEO, "eats", ONCA, 1),
    (MINOR, "pollinates", ROBUR, 4),
]


def species_under(key):
    children = {}
    for t, parent, *_ in TREE:
        children.setdefault(parent, []).append(t)
    stack, found = [key], []
    while stack:
        k = stack.pop()
        if k in SPECIES:
            found.append(k)
        stack.extend(children.get(k, []))
    return found


def aggregates(key):
    """Los mismos conteos que pipeline/aggregates.py, calculados a mano."""
    sp = [SPECIES[k] for k in species_under(key)]
    text = [s for s in sp if set(s["texts"]) - {"reference"}]
    agg = {
        "speciesCount": len(sp),
        "withImage": sum(s["images"] > 0 for s in sp),
        "withSound": sum(s["sounds"] > 0 for s in sp),
        "withText": len(text),
        "withCommonName": sum(bool(s["commonNames"]) for s in sp),
        "withContent": sum(bool(s["images"] or s["sounds"] or s in text or s["commonNames"])
                           for s in sp),
    }
    if key not in SPECIES:
        codes = sorted({s["iucn"] for s in sp if s["iucn"]})
        agg["countries"] = sorted({c for s in sp for c in s["countries"]})
        agg["iucnCodes"] = codes
        agg["iucnCounts"] = [sum(s["iucn"] == c for s in sp) for c in codes]
    return agg


def load_fixture(driver):
    driver.execute_query("MATCH (n) DETACH DELETE n")
    # Sin las líneas de comentario: uno pegado arriba de un CREATE escondía el CREATE entero.
    code = "\n".join(line for line in SCHEMA.splitlines() if not line.lstrip().startswith("//"))
    for statement in code.split(";"):
        if statement.strip():
            driver.execute_query(statement)
    for key, parent, rank, name, kingdom in TREE:
        props = {"taxonID": key, "name": name, "nameLower": name.lower(), "rank": rank,
                 "kingdom": kingdom, "scientific_name": name, **aggregates(key)}
        sp = SPECIES.get(key)
        if key == ONCA:   # GoaT: sin tamaño de genoma directo (solo estimado, se descarta)
            props.update(ncbiTaxonID="9690", chromosomeNumber=38, haploidNumber=19,
                         assemblyLevel="Chromosome", assemblySpan=2487960463,
                         karyotypeAccession="GCF_046562885.1", karyotypeNames=["A1", "X"],
                         karyotypeLengths=[239000000, 129000000])
        if sp:
            props.update(commonNames=sp["commonNames"],
                         commonNamesLanguages=sp["commonNamesLanguages"],
                         conservation_overall_code=sp["iucn"], synonyms=sp.get("synonyms", []))
        label = rank[0].upper() + rank[1:]
        driver.execute_query(f"CREATE (t:Taxon:{label}) SET t = $props", props=props)
        if parent is not None:
            driver.execute_query("""MATCH (p:Taxon {taxonID: $p}), (c:Taxon {taxonID: $c})
                                    CREATE (p)-[:HAS_CHILD]->(c)""", p=parent, c=key)
    for code, continent in CONTINENT.items():
        driver.execute_query("""MERGE (k:Continent {name: $continent})
                                CREATE (:Country {key: $code, name: $code})-[:PART_OF]->(k)""",
                             code=code, continent=continent)
    for key, sp in SPECIES.items():
        for i in range(sp["images"]):
            driver.execute_query("""MATCH (s:Taxon {taxonID: $k})
                CREATE (s)-[:HAS_MEDIA]->(:Media {media_type: 'image', url: $url})""",
                k=key, url=f"https://img/{key}/{i}.jpg")
        for i in range(sp["sounds"]):
            driver.execute_query("""MATCH (s:Taxon {taxonID: $k})
                CREATE (s)-[:HAS_MEDIA]->(:Media {media_type: 'sound', url: $url, creator: 'Ana Grabadora',
                                                 source_name: 'xeno_canto', duration: '0:42'})""",
                k=key, url=f"https://snd/{key}/{i}.mp3")
        for kind in sp["texts"]:
            driver.execute_query("""MATCH (s:Taxon {taxonID: $k})
                CREATE (s)-[:HAS_DESCRIPTION]->(:Description {type: $type, text: 'texto', lang: 'en'})""",
                k=key, type=kind)
        for code, n in sp["countries"].items():
            driver.execute_query("""MATCH (s:Taxon {taxonID: $k}), (c:Country {key: $code})
                CREATE (s)-[:FOUND_IN {records: $n, observations: $n, specimens: 0,
                                       inaturalist: $n / 2, ebird: 0, status: ''}]->(c)""",
                k=key, code=code, n=n)
    for subject, type_, obj, records in INTERACTIONS:
        driver.execute_query("""MATCH (a:Taxon {taxonID: $a}), (b:Taxon {taxonID: $b})
            CREATE (a)-[:INTERACTS {type: $t, records: $n, refs: 1, datasets: 1,
                                    source: 'globi'}]->(b)""",
            a=subject, b=obj, t=type_, n=records)
    # Lo que 04_export precalcula en cada país: especies por reino, de más a menos.
    driver.execute_query("""MATCH (co:Country)
        OPTIONAL MATCH (s:Species)-[:FOUND_IN]->(co)
        WITH co, s.kingdom AS k, count(s) AS n ORDER BY n DESC, k
        WITH co, [x IN collect({k: k, n: n}) WHERE x.n > 0] AS ks
        SET co.kingdoms = [x IN ks | x.k], co.kingdomCounts = [x IN ks | x.n]""")
    driver.execute_query("CALL db.awaitIndexes(60)")


def setUpModule():
    try:
        driver = GraphDatabase.driver(TEST_URI, auth=None)
        driver.verify_connectivity()
    except Exception as e:  # noqa: BLE001
        raise unittest.SkipTest(f"sin Neo4j de prueba en {TEST_URI}: {e}")
    with driver:
        load_fixture(driver)


class ApiTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(app)
        cls.client.__enter__()  # corre el lifespan

    @classmethod
    def tearDownClass(cls):
        cls.client.__exit__(None, None, None)

    def get(self, path, status=200, **kw):
        r = self.client.get(path, **kw)
        self.assertEqual(r.status_code, status, r.text)
        return r.json() if status == 200 else r

    def test_stats(self):
        self.assertEqual(self.get("/stats"), {"total_species": 4, "with_description": 3,
                                              "with_image": 2, "with_sound": 1})

    def test_species_detail(self):
        s = self.get(f"/species/{ONCA}")
        self.assertEqual((s["key"], s["name"], s["conservation_overall_code"]),
                         (ONCA, "Panthera onca", "NT"))
        self.assertEqual([x["name"] for x in s["lineage"]],
                         ["Biota", "Eukaryota", "Animalia", "Chordata", "Mammalia", "Carnivora",
                          "Felidae", "Panthera", "Panthera onca"])
        self.assertEqual((len(s["media"]), len(s["descriptions"]), len(s["distribution"])),
                         (3, 2, 2))
        self.assertEqual(sorted(s["continents"]), ["North America", "South America"])
        self.assertEqual([(d["country"], d["records"]) for d in s["distribution"]],
                         [("BR", 97445), ("MX", 6616)])   # de más a menos registros
        rel = s["relatives"]
        self.assertEqual((rel["parent"]["key"], rel["grandparent"]["key"]), (2435194, 9703))
        self.assertEqual([x["key"] for x in rel["siblings"]], [LEO])
        leo = rel["siblings"][0]  # mismos campos que un hijo de lámina
        self.assertEqual((leo["flags"]["images"], leo["common_names"], leo["conservation"]),
                         (1, ["león", "lion"], "VU"))
        self.assertEqual((rel["siblings_total"], rel["parent_siblings_total"], rel["parent_siblings"]),
                         (1, 0, []))
        self.assertEqual(rel["parent"]["flags"]["species"], 2)

    def test_species_interactions(self):
        groups = self.get(f"/species/{ONCA}")["interactions"]
        # Por tipo y dirección: lo que come (de más a menos registros) y luego quién lo come.
        self.assertEqual([(g["type"], g["out"], g["total"], [x["key"] for x in g["items"]])
                          for g in groups],
                         [("eats", True, 2, [50, MINOR]), ("eats", False, 1, [LEO])])
        leo = groups[1]["items"][0]
        self.assertEqual((leo["rank"], leo["common_names"], leo["image"], leo["source"], leo["quote"]),
                         ("species", ["león", "lion"], f"https://img/{LEO}/0.jpg", "globi", None))
        self.assertEqual(self.get(f"/species/{LEO}")["interactions"][0]["items"][0]["key"], ONCA)
        self.assertEqual(self.get(f"/species/{ROBUR}")["interactions"][0]["type"], "pollinates")

    def test_species_genome(self):
        g = self.get(f"/species/{ONCA}")["genome"]
        self.assertEqual((g["ncbi"], g["chromosome_number"], g["haploid_number"], g["genome_size"]),
                         ("9690", 38, 19, None))
        self.assertEqual(g["karyotype"], {"accession": "GCF_046562885.1", "names": ["A1", "X"],
                                          "lengths": [239000000, 129000000]})
        self.assertIsNone(self.get(f"/species/{LEO}")["genome"])

    def test_ask_is_private(self):
        """Solo un JWT de Access firmado por el equipo, con la audiencia y el correo permitidos."""
        import time as _time

        import jwt
        from cryptography.hazmat.primitives.asymmetric import rsa

        from app import access, rag
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        other = rsa.generate_private_key(public_exponent=65537, key_size=2048)

        class Jwks:   # en lugar de pedir las llaves públicas a Cloudflare
            def get_signing_key_from_jwt(self, token):
                return type("K", (), {"key": key.public_key()})()

        def token(signer=key, aud="aud-1", email="remi@example.org", exp=3600,
                  iss="https://equipo.example"):
            now = int(_time.time())
            return jwt.encode({"aud": aud, "iss": iss, "email": email, "iat": now,
                               "exp": now + exp}, signer, algorithm="RS256")

        body = {"question": "¿Qué come el jaguar?"}

        def post(tok=None):
            return self.client.post("/ask", json=body,
                                    headers={"Cf-Access-Jwt-Assertion": tok} if tok else {})

        saved = (rag.ENABLED, main.PROD, rag.ask, access.CONFIGURED, access.TEAM, access.AUD,
                 access.EMAILS, access._jwks)
        try:
            rag.ENABLED, main.PROD = False, True
            self.assertEqual(post(token()).status_code, 404)              # sin Wicker
            rag.ENABLED, access.CONFIGURED = True, False
            self.assertEqual(post(token()).status_code, 404)              # Access sin configurar
            access.CONFIGURED, access.TEAM, access.AUD = True, "equipo.example", "aud-1"
            access.EMAILS, access._jwks = {"remi@example.org"}, Jwks()
            rag.ask = lambda q: {"answer": "ok", "citations": [], "not_found": False}
            self.assertEqual(post().status_code, 403)                     # sin cabecera
            self.assertEqual(post("inventada").status_code, 403)          # cabecera falsa
            self.assertEqual(post(token(signer=other)).status_code, 403)  # otra firma
            self.assertEqual(post(token(aud="otra-app")).status_code, 403)
            self.assertEqual(post(token(iss="https://otro.example")).status_code, 403)
            self.assertEqual(post(token(exp=-60)).status_code, 403)       # vencido
            self.assertEqual(post(token(email="alguien@example.org")).status_code, 403)
            r = post(token(email="Remi@Example.org"))
            self.assertEqual((r.status_code, r.json()["answer"]), (200, "ok"))
            self.assertEqual(self.client.post("/ask", json={"question": "x"}, headers={
                "Cf-Access-Jwt-Assertion": token()}).status_code, 422)
            main._asked.clear()
            limit, main.ASK_PER_HOUR = main.ASK_PER_HOUR, 2
            try:
                self.assertEqual([post(token()).status_code for _ in range(3)], [200, 200, 429])
            finally:
                main.ASK_PER_HOUR = limit
                main._asked.clear()
        finally:
            (rag.ENABLED, main.PROD, rag.ask, access.CONFIGURED, access.TEAM, access.AUD,
             access.EMAILS, access._jwks) = saved

    def test_ask_wicker_down_is_503(self):
        """Wicker caído o una respuesta rota del modelo: 503 con Retry-After, nunca 500."""
        import urllib.error
        from app import rag
        saved = (rag.ENABLED, main.PROD, rag.WICKER_URL)
        try:
            rag.ENABLED, main.PROD, rag.WICKER_URL = True, False, "http://127.0.0.1:9"  # nadie escucha
            r = self.client.post("/ask", json={"question": "¿Qué come el jaguar?"})
            self.assertEqual(r.status_code, 503)
            self.assertIn("retry-after", r.headers)
        finally:
            rag.ENABLED, main.PROD, rag.WICKER_URL = saved
            main._asked.clear()

    def test_interactions_cap_per_group(self):
        from app import queries
        groups = queries.interactions(ONCA, per_group=1)
        self.assertEqual([(g["total"], len(g["items"])) for g in groups], [(2, 1), (1, 1)])
        self.assertEqual(groups[0]["items"][0]["key"], 50)   # el de más registros

    def test_key_out_of_int64(self):
        self.get("/species/99999999999999999999", status=422)  # antes, 500 del driver

    def test_heavy_routes_wait_then_503(self):
        slots, wait = main._heavy, main.HEAVY_WAIT
        main._heavy, main.HEAVY_WAIT = asyncio.Semaphore(0), 0.1  # sin lugares libres
        try:
            self.assertIn("retry-after", self.get("/taxon/1/gallery", status=503).headers)
            self.get("/stats")  # las rutas ligeras no esperan lugar
        finally:
            main._heavy, main.HEAVY_WAIT = slots, wait

    def test_species_404(self):
        self.get("/species/9703", status=404)  # una familia no es especie
        self.get("/species/999", status=404)

    def test_taxon_node(self):
        t = self.get("/taxon/2435194")
        self.assertEqual((t["child_rank"], t["species_count"], t["children_total"]),
                         ("species", 2, 2))
        self.assertEqual(t["countries"], ["BR", "KE", "MX"])
        a = aggregates(2435194)  # flags del nodo: los agregados de todo el subárbol, no de una página
        self.assertEqual(t["flags"], {"species": a["speciesCount"], "images": a["withImage"],
                                      "sounds": a["withSound"], "descriptions": a["withText"],
                                      "common_names": a["withCommonName"]})
        onca = next(c for c in t["children"] if c["key"] == ONCA)
        self.assertEqual(onca["flags"], {"images": 2, "sounds": 1, "descriptions": 1,
                                         "etymology": 0, "countries": 2})
        self.assertIn(onca["image"], onca["images"])
        self.assertEqual(len(onca["images"]), 2)
        self.assertEqual(onca["common_names"], ["yaguar", "jaguar", "onça-pintada"])  # es, en, resto
        self.assertEqual(t["lineage"][-1]["key"], 2435194)
        self.get(f"/taxon/{ONCA}", status=404)

    def test_taxon_children_mixed_ranks_and_paging(self):
        # Rango más alto primero aunque el nombre ordene después (Mammalia > Jaguaria).
        t = self.get("/taxon/44?limit=1")
        self.assertEqual(t["children_total"], 2)
        self.assertEqual(t["child_ranks"], [{"rank": "class", "n": 1}, {"rank": "genus", "n": 1}])
        self.assertEqual([c["name"] for c in t["children"]], ["Mammalia"])
        t = self.get("/taxon/44?limit=1&offset=1")
        self.assertEqual([c["name"] for c in t["children"]], ["Jaguaria"])
        self.assertEqual(t["children"][0]["flags"]["species"], 1)

    def test_gallery(self):
        g = self.get("/taxon/-1/gallery")
        self.assertEqual([s["key"] for s in g["species"]], [LEO, ONCA])
        self.assertEqual(g["total"], 2)

    def test_sounds(self):
        s = self.get("/taxon/1/sounds")
        leaf = next(n for n in s["nodes"] if n["key"] == ONCA)
        self.assertEqual([x["url"] for x in leaf["sounds"]], [f"https://snd/{ONCA}/0.mp3"])
        self.assertEqual(leaf["sounds"][0]["creator"], "Ana Grabadora")
        self.assertEqual(leaf["common_names"][0], "yaguar")  # español primero
        self.assertEqual(s["root_id"], "kingdom:1")
        self.assertEqual(len(s["edges"]), 6)  # Animalia ... Panthera onca
        self.assertEqual([c["key"] for c in s["children_pool"]["genus:2435194"]], [ONCA])

    def test_infographic(self):
        r = self.client.get("/taxon/-1/infographic")
        self.assertEqual(r.headers["cache-control"], "no-store")
        i = r.json()
        self.assertEqual(i["by_kingdom"], [{"kingdom": "Animalia", "count": 3},
                                           {"kingdom": "Plantae", "count": 1}])
        self.assertEqual(i["conservation"][0]["count"], 1)
        featured = {f["key"] for f in i["featured"]}
        self.assertTrue(featured <= {ONCA, LEO, ROBUR}, featured)  # minor no tiene contenido
        self.assertEqual(len(featured), len(i["featured"]))

    def test_random_descendants(self):
        for _ in range(5):
            keys = [s["key"] for s in self.get("/random/1?n=5")]
            self.assertTrue(set(keys) <= {ONCA, LEO}, keys)  # minor no tiene imagen
            self.assertEqual(len(keys), len(set(keys)))
        onca = next(s for s in self.get("/random/1?n=5") if s["key"] == ONCA)
        self.assertEqual(onca["common_names"][0], "yaguar")  # tarjetas: español primero

    def test_random_pool(self):
        keys = {s["key"] for s in self.get("/random/pool?kingdoms=Animalia&n=5")}
        self.assertTrue(keys <= {ONCA, LEO} and keys, keys)
        self.assertEqual(self.get("/random/pool?kingdoms=Plantae&n=3"), [])  # sin imágenes

    def test_graph(self):
        g = self.get("/graph")
        self.assertEqual(g["center"], "biota:-1")
        ids = {n["id"] for n in g["nodes"]}
        self.assertTrue({"domain:-2", "kingdom:1", "kingdom:6"} <= ids)
        g = self.get("/graph/44")
        self.assertEqual(g["nodes"][1]["name"], "Mammalia")  # más especies primero

    def test_search_puts_exact_first(self):
        r = self.get("/search?q=jaguar")
        self.assertEqual(r["results"][0]["key"], ONCA)
        top = r["results"][0]
        self.assertEqual(top["common_names"], ["yaguar", "jaguar", "onça-pintada"])  # es, en, sin repetidos
        self.assertEqual(top["parent"], "Panthera")
        self.assertEqual(self.get("/search?q=felis onca")["results"][0]["synonym_match"], "Felis onca")
        self.assertIn(MINOR, [x["key"] for x in r["results"]])
        r = self.get("/search?q=jaguar&offset=1&limit=1")
        self.assertEqual([x["key"] for x in r["results"]], [MINOR])

    def test_search_ignores_accents_and_stop_words(self):
        for q in ("leon", "león", "LEÓN"):
            top = self.get(f"/search?q={q}")["results"][0]
            self.assertEqual((top["key"], top["exact"]), (LEO, True), q)
        # El analizador sin acentos quita stop words del inglés; la consulta también.
        self.assertEqual(self.get("/search?q=pedunculate the oak")["results"][0]["key"], ROBUR)

    def test_species_of_the_day_is_stable(self):
        a, b = self.get("/today"), self.get("/today")
        self.assertEqual(a["key"], b["key"])
        self.assertIn(a["key"], [ONCA, LEO])  # las únicas con imagen; prefiere con texto
        self.assertGreater(a["flags"]["images"], 0)
        self.assertRegex(a["date"], r"^\d{4}-\d{2}-\d{2}$")
        self.assertEqual(self.client.get("/today").headers["cache-control"], "no-store")

    def test_share_cards(self):
        r = self.client.get(f"/share?path=/species/{ONCA}")
        self.assertEqual(r.status_code, 200)
        self.assertIn("text/html", r.headers["content-type"])
        self.assertIn('og:title" content="Panthera onca (yaguar) · LinNeo"', r.text)
        self.assertIn(f'og:url" content="https://linneo.remlam.dev/species/{ONCA}"', r.text)
        r = self.client.get("/share?path=/map/country/mx").text
        self.assertIn("México · LinNeo", r)
        r = self.client.get("/share?path=/taxon/family/9703/gallery").text
        self.assertIn("Galería de Felidae · Familia", r)
        # Ruta desconocida o llave inexistente: la tarjeta del inicio, sin 404.
        for p in ("/no-existe", "/species/123456789"):
            r = self.client.get(f"/share?path={p}").text
            self.assertIn('og:url" content="https://linneo.remlam.dev/"', r)
        # Lo que viene de la ruta nunca sale sin escapar.
        self.assertNotIn("<script>", self.client.get('/share?path=/x"><script>').text)
        self.assertEqual(self.client.get("/share?path=sin-barra").status_code, 422)

    def test_sitemap(self):
        r = self.client.get("/sitemap.xml")
        self.assertEqual(r.status_code, 200)
        self.assertIn("application/xml", r.headers["content-type"])
        self.assertIn("<loc>https://linneo.remlam.dev/taxon/family/9703</loc>", r.text)
        self.assertIn("<loc>https://linneo.remlam.dev/map/country/MX</loc>", r.text)
        self.assertNotIn("/taxon/genus/", r.text)   # géneros y especies, por sus láminas

    def test_search_escapes_lucene(self):
        self.get('/search?q=panth*"era')
        # Palabras de una letra se descartan (veinte tronaban Lucene) y sobran las de más de 6.
        self.assertEqual(self.get("/search?q=a b c d e f g h i j k")["results"], [])
        self.get("/search?q=jaguar " + " ".join(["xx"] * 20))

    def test_search_clades(self):
        r = self.get("/search/clades/species?q=onca")
        self.assertEqual(r["groups"][0]["items"][0]["key"], ONCA)
        self.assertEqual(r["groups"][0]["items"][0]["parent"], "Panthera")
        r = self.get("/search/clades/species?q=onc&mode=starts")
        self.assertEqual([i["key"] for g in r["groups"] for i in g["items"]], [ONCA])
        r = self.get("/search/clades/species?q=pan&mode=starts")
        self.assertEqual(r["groups"], [])
        self.assertIn("genus", self.get("/search/clades?q=panth")["groups"])
        self.get("/search/clades/tribe?q=onca", status=422)
        self.get("/search/clades?q=pa", status=422)  # con 2 letras la subcadena tarda segundos
        self.assertEqual(self.get("/search/clades/species?q=ONCA")["groups"][0]["items"][0]["key"], ONCA)

    def test_filter(self):
        self.assertEqual([x["key"] for x in self.get("/filter?country=mx")["results"]], [ONCA])
        self.assertEqual(self.get("/filter?country=MX&kingdom=Plantae")["results"], [])
        self.get("/filter?kingdom=Plantae", status=422)  # sin país sería un escaneo completo

    def test_country(self):
        c = self.get("/map/country/mx")
        self.assertEqual((c["continent"], c["species_count"]), ("North America", 1))
        self.assertEqual(c["by_kingdom"], [{"kingdom": "Animalia", "n": 1}])
        self.assertEqual((c["children_total"], c["children"][0]["common_names"][0]), (1, "yaguar"))
        self.assertEqual(c["children"][0]["records"], 6616)
        c = self.get("/map/country/MX?kingdom=Plantae")
        self.assertEqual((c["children"], c["children_total"]), ([], 0))
        self.get("/map/country/zz", status=404)
        self.get("/map/country/mex", status=422)
        self.get("/map/country/mx?offset=100001", status=422)

    def test_etag_short_circuits(self):
        r = self.client.get("/stats")
        etag = r.headers["etag"]
        self.assertIn("max-age", r.headers["cache-control"])
        r = self.client.get("/stats", headers={"If-None-Match": etag})
        self.assertEqual(r.status_code, 304)

    def test_cors_only_own_origin(self):
        ok = self.client.get("/stats", headers={"Origin": "http://localhost:5135"})
        self.assertEqual(ok.headers.get("access-control-allow-origin"), "http://localhost:5135")
        bad = self.client.get("/stats", headers={"Origin": "https://evil.example"})
        self.assertIsNone(bad.headers.get("access-control-allow-origin"))

    def test_rate_limit(self):
        burst, main.RATE_BURST = main.RATE_BURST, 3
        main._buckets.clear()
        try:
            for _ in range(3):
                self.get("/")
            r = self.get("/", status=429)
            self.assertGreaterEqual(int(r.headers["retry-after"]), 1)
            # Fuera de prod CF-Connecting-IP no cuenta: falsificarlo no da otra cubeta.
            self.get("/", status=429, headers={"CF-Connecting-IP": "203.0.113.9"})
            main.PROD = True  # detrás del túnel, cada IP real tiene su cubeta
            self.get("/", headers={"CF-Connecting-IP": "203.0.113.9"})
        finally:
            main.RATE_BURST, main.PROD = burst, False
            main._buckets.clear()


if __name__ == "__main__":
    unittest.main()
