[![Made with Python](https://raw.githubusercontent.com/RemiH06/ReadMyWidgets/main/badges/made-with-python.svg)](https://github.com/RemiH06/LinNeo)
[![Neo4j](https://img.shields.io/badge/-Neo4j-008CC1?style=for-the-badge&logo=neo4j&logoColor=white)](https://neo4j.com)
[![React](https://img.shields.io/badge/-React-20232A?style=for-the-badge&logo=react&logoColor=61DAFB)](https://react.dev)
[![Data-GBIF](https://img.shields.io/badge/Data-GBIF-4CAF50?style=for-the-badge)](https://www.gbif.org)
[![Uses Git](https://raw.githubusercontent.com/RemiH06/ReadMyWidgets/main/badges/uses-git.svg)](https://github.com/RemiH06/LinNeo)

```ascii
██╗     ██╗███╗   ██╗███╗   ██╗███████╗ ██████╗
██║     ██║████╗  ██║████╗  ██║██╔════╝██╔═══██╗
██║     ██║██╔██╗ ██║██╔██╗ ██║█████╗  ██║   ██║
██║     ██║██║╚██╗██║██║╚██╗██║██╔══╝  ██║   ██║
███████╗██║██║ ╚████║██║ ╚████║███████╗╚██████╔╝
╚══════╝╚═╝╚═╝  ╚═══╝╚═╝  ╚═══╝╚══════╝ ╚═════╝
        by RemLam (@RemiH06)        version 2.13
```

[![Maintained](https://img.shields.io/badge/Maintained%3F-yes-green.svg?style=for-the-badge)](https://linneo.remlam.dev)
[![AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg?style=for-the-badge)](LICENSE)

## Overview

<p align="center"><img src="frontend/public/logo.svg" alt="LinNeo logo: a butterfly, the letters L and N with a vine, and a brace" width="320"></p>

### General Description

**LinNeo** is the tree of life as a graph you can walk. It takes the GBIF Backbone Taxonomy
(2.6 million species under their full lineage, from Biota to species) and enriches every node
with photographs, recordings, Wikipedia texts, common names, conservation status and the
countries where the species has GBIF records. It runs at **[linneo.remlam.dev](https://linneo.remlam.dev)**.

The reading interface borrows its form from Linnaeus's *Systema Naturae*: each plate gathers
the children of a group under a typographic brace, every kingdom has its own pigment, and at
night the paper turns into a cyanotype. It started as a research tool for my book
[100%](https://github.com/RemiH06/100), to design invented species on top of real
biodiversity patterns.

Technical documentation (pipeline, graph model, API, deployment):
**[linneo.remlam.dev/docs](https://linneo.remlam.dev/docs/)**. Sources, licenses and citations:
**[linneo.remlam.dev/creditos](https://linneo.remlam.dev/creditos)**.

| | |
|---|---|
| ![Home with the tree graph](docs/img/01-inicio.webp) | ![Species page of the jaguar](docs/img/04-ficha-jaguar.webp) |
| ![Kingdom Animalia plate](docs/img/03-lamina-animalia.webp) | ![Kinship graph at night](docs/img/05-ficha-jaguar-parentesco.webp) |

```diff
- Building the graph from scratch needs about 15 GB of disk (8 GB of sources, 5 GB of store), Docker and a free GBIF.org account (for the occurrence download).
- The GBIF backbone is frozen at 2023-08-28; species described or renamed since then are not in the tree.
```

## Installation

1. Clone the repository and create the configuration:

```bash
git clone https://github.com/RemiH06/LinNeo.git && cd LinNeo
cp .env.example .env      # Neo4j, GBIF_USER/GBIF_PASSWORD, XENO_CANTO_API_KEY
python -m venv .venv && .venv/bin/pip install -r pipeline/requirements.txt -r backend/requirements.txt
```

2. Build the data and load the graph (one to several hours, mostly downloads):

```bash
docker compose -f ops/compose.yml up -d neo4j
bash ops/build.sh
.venv/bin/python pipeline/04_export.py
bash ops/import.sh
.venv/bin/python pipeline/05_check_graph.py
```

3. Run the API and the interface:

```bash
.venv/bin/python -m uvicorn app.main:app --app-dir backend --port 8035
cd frontend && npm ci && npm run dev          # http://localhost:5135
```

4. Tests:

```bash
python -m unittest discover -s pipeline/tests
docker compose -f ops/compose.yml --profile test up -d neo4j-test
python -m unittest discover -s backend/tests
```

Production (read-only Neo4j, unprivileged API and Caddy, restore from a dump) is described in
the [docs](https://linneo.remlam.dev/docs/#ops).

## Features

- Every taxon of the GBIF backbone keyed by `taxonID`, with invariants checked before anything is published: one parent, a higher rank, reachable from Biota, no cycles.
- Sources matched by id first and by unique name second; ambiguous names are rejected and logged, never guessed.
- Distribution from real records: species × country counts from a GBIF SQL download, split into observations, specimens, iNaturalist and eBird, and native or introduced status for plants from Kew's WCVP.
- Species interactions from GloBI (who eats, pollinates, parasitizes or hosts whom), 2.5 million links matched to the tree.
- Interactions read from English Wikipedia summaries by a local language model (8,300 links, about 9 in 10 right in hand-checked samples), each shown with the sentence it came from.
- Private question answering over the graph (behind Cloudflare Access), answering only from graph data and citing species pages.
- Genome data from GoaT and NCBI Datasets: genome size, chromosome number, best assembly and a schematic karyotype.
- Plates grouped by rank under a brace, with filters kept in the URL; species pages with lineage, texts, plates, recordings with sonogram, range map and a kinship graph.
- Home graph in 2D or 3D (Three.js, loaded only on demand), species of the day and random species weighted to be uniform over the subtree.
- Accent-insensitive search over scientific names, synonyms and common names.
- Map explorer and country pages, image galleries, sound trees and printable infographics.
- Day and night themes with a pigment per kingdom, textures and Haeckel engravings; an accessibility audit (contrast, names, headings, touch targets) on every route in both themes.
- Link previews with the species name, summary and photograph.
- Two species side by side: shared ranks, the rank where they split, and countries in common.
- Wikimedia thumbnails served through a cache in the homelab (nginx), with a fallback to Wikimedia when it refuses a cold one.

## Future Features

None planned right now: version 2 is complete.

## Autoría

por RemLam ([@RemiH06](https://github.com/RemiH06))
