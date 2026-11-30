"""Registros de GBIF por especie y país (RF-09), con una SQL download.

    python pipeline/fetchers/gbif_occurrences_fetcher.py            # pide (o retoma) y espera
    python pipeline/fetchers/gbif_occurrences_fetcher.py --validar  # solo valida la consulta

Una sola descarga agregada en GBIF: una fila por (especie, país) con el total de
registros y su desglose (observación, espécimen, iNaturalist, eBird). iNaturalist
(grado de investigación) y eBird ya vienen dentro de GBIF: no se suman aparte.

Fuera: registros sin especie o sin país, ausencias (`occurrencestatus` es
DETECTED / NOT_DETECTED, ya no PRESENT), con problemas geoespaciales, especímenes
vivos (zoológicos y jardines botánicos no son distribución) y fósiles.

La tabla SQL ya está organizada por Catalogue of Life (COL XR): `specieskey` trae
llaves como "9L82" aunque el esquema diga INT, y `checklistKey` no aplica a las SQL
downloads (probado 2026-11-29). Por eso sale el nombre de la especie con su reino,
y 03_enrich lo casa por nombre contra el backbone de 2023 (sinónimos incluidos).

Pide cuenta de GBIF.org: GBIF_USER (el usuario, no el correo) y GBIF_PASSWORD en
el .env de la raíz. La descarga tarda de minutos a horas en armarse; la llave se
guarda en download.json, así que cortar y volver a correr retoma la misma.

Salida (biodiversity_data/gbif_occurrences/):
  occurrence_counts.tsv  species, kingdom, countrycode, n, obs, esp, inat, ebird
  download.json          llave, DOI, fecha y total, para citar (GBIF pide el DOI)
"""
import json
import os
import sys
import time
import zipfile
from pathlib import Path

import requests
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA, REPO  # noqa: E402

API = "https://api.gbif.org/v1/occurrence/download"
OUT = DATA / "gbif_occurrences"
STATE = OUT / "download.json"
TSV = OUT / "occurrence_counts.tsv"
INATURALIST = "50c9509d-22c7-4a22-a47d-8c48425ef4a7"   # iNaturalist Research-grade Observations
EBIRD = "4fa7b334-ce0d-4e88-aaae-2e0c138d049e"         # EOD – eBird Observation Dataset
OBSERVATION = "'HUMAN_OBSERVATION', 'MACHINE_OBSERVATION', 'OBSERVATION'"
SPECIMEN = "'PRESERVED_SPECIMEN', 'MATERIAL_SAMPLE', 'MATERIAL_CITATION'"
POLL_S = 120

SQL = f"""SELECT species, kingdom, countrycode, COUNT(*) AS n,
  SUM(CASE WHEN basisofrecord IN ({OBSERVATION}) THEN 1 ELSE 0 END) AS obs,
  SUM(CASE WHEN basisofrecord IN ({SPECIMEN}) THEN 1 ELSE 0 END) AS esp,
  SUM(CASE WHEN datasetkey = '{INATURALIST}' THEN 1 ELSE 0 END) AS inat,
  SUM(CASE WHEN datasetkey = '{EBIRD}' THEN 1 ELSE 0 END) AS ebird
FROM occurrence
WHERE species IS NOT NULL AND kingdom IS NOT NULL AND countrycode IS NOT NULL
  AND occurrencestatus = 'DETECTED' AND hasgeospatialissues = FALSE
  AND basisofrecord <> 'LIVING_SPECIMEN' AND basisofrecord <> 'FOSSIL_SPECIMEN'
GROUP BY species, kingdom, countrycode"""
BODY = {"format": "SQL_TSV_ZIP", "sql": " ".join(SQL.split()), "sendNotification": True}


def credentials():
    load_dotenv(REPO / ".env")
    user, password = os.getenv("GBIF_USER", "").strip(), os.getenv("GBIF_PASSWORD", "")
    if not user or not password:
        raise SystemExit("Falta GBIF_USER o GBIF_PASSWORD en el .env de la raíz (cuenta de GBIF.org).")
    return user, password


def validate():
    r = requests.post(f"{API}/request/validate", json=BODY, timeout=60)
    if r.status_code != 201:
        raise SystemExit(f"GBIF rechazó la consulta ({r.status_code}): {r.text[:500]}")
    print("Consulta válida.")


def submit(auth):
    r = requests.post(f"{API}/request", json=BODY, auth=auth, timeout=60)
    if r.status_code == 401:
        raise SystemExit("GBIF no aceptó el usuario o la contraseña (usa el nombre de usuario, no el correo).")
    r.raise_for_status()
    key = r.text.strip()
    STATE.write_text(json.dumps({"key": key, "sql": BODY["sql"]}, indent=2), encoding="utf-8")
    print(f"Pedida: {key}")
    return key


def wait(key):
    while True:
        meta = requests.get(f"{API}/{key}", timeout=60).json()
        status = meta.get("status")
        print(f"{time.strftime('%H:%M')} {key}: {status}", flush=True)
        if status == "SUCCEEDED":
            return meta
        if status in ("KILLED", "CANCELLED", "FAILED", "FILE_ERASED"):
            STATE.unlink(missing_ok=True)   # la próxima corrida pide una nueva
            raise SystemExit(f"La descarga {key} terminó en {status}.")
        time.sleep(POLL_S)


def fetch(meta):
    zpath = OUT / f"{meta['key']}.zip"
    if not zpath.exists():
        part = zpath.with_suffix(".part")
        with requests.get(meta["downloadLink"], stream=True, timeout=120) as r:
            r.raise_for_status()
            with open(part, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
        part.rename(zpath)
    with zipfile.ZipFile(zpath) as z:
        data = [i for i in z.infolist() if not i.is_dir() and not i.filename.endswith((".json", ".xml"))]
        if len(data) != 1:
            raise SystemExit(f"Esperaba un solo archivo de datos en {zpath.name}: {[i.filename for i in data]}")
        with z.open(data[0]) as src, open(TSV.with_suffix(".part"), "wb") as dst:
            while chunk := src.read(1 << 20):
                dst.write(chunk)
    zpath.unlink()
    # GBIF da SUCCEEDED aunque la consulta no devuelva filas (solo el encabezado).
    with open(TSV.with_suffix(".part"), encoding="utf-8") as f:
        if sum(1 for _ in zip(range(2), f)) < 2:
            TSV.with_suffix(".part").unlink()
            raise SystemExit(f"La descarga {meta['key']} salió vacía: revisar la consulta, "
                             f"y borrar {STATE.name} para pedir otra.")
    TSV.with_suffix(".part").replace(TSV)
    state = {"key": meta["key"], "doi": meta.get("doi"), "created": meta.get("created"),
             "total_records": meta.get("totalRecords"), "license": meta.get("license"),
             "sql": BODY["sql"]}
    STATE.write_text(json.dumps(state, indent=2), encoding="utf-8")
    print(f"{TSV.name}: {TSV.stat().st_size / 1e6:.0f} MB · DOI {state['doi']} · {state['total_records']:,} registros")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    validate()
    if "--validar" in sys.argv:
        return
    state = json.loads(STATE.read_text(encoding="utf-8")) if STATE.exists() else {}
    if state.get("doi") and TSV.exists():
        print(f"Ya está: {state['key']} (DOI {state['doi']}). Borra {STATE.name} para pedir otra.")
        return
    key = state.get("key") or submit(credentials())
    fetch(wait(key))


if __name__ == "__main__":
    main()
