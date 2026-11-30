CREATE CONSTRAINT taxon_id IF NOT EXISTS FOR (t:Taxon) REQUIRE t.taxonID IS UNIQUE;
CREATE CONSTRAINT country_key IF NOT EXISTS FOR (c:Country) REQUIRE c.key IS UNIQUE;
// Sin acentos ("arana" encuentra "araña"): standard-folding también quita stop words del
// inglés, y la API las quita de la consulta (queries.STOP_WORDS).
CREATE FULLTEXT INDEX taxon_search IF NOT EXISTS
  FOR (t:Taxon) ON EACH [t.name, t.synonyms, t.commonNames]
  OPTIONS {indexConfig: {`fulltext.analyzer`: 'standard-folding'}};
// Búsqueda por subcadena en un rango (/search/clades): índice de trigramas.
CREATE TEXT INDEX taxon_name_lower IF NOT EXISTS FOR (t:Taxon) ON (t.nameLower);
CALL db.awaitIndexes(1800);
