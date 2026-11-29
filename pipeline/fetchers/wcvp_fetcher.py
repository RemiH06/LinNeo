"""Distribución nativa/introducida de plantas (RF-09): WCVP de Kew y la tabla TDWG para pasarla a países.

    python pipeline/fetchers/wcvp_fetcher.py

- WCVP (World Checklist of Vascular Plants, Royal Botanic Gardens, Kew; CC BY 4.0):
  wcvp.zip trae nombres y distribución por región botánica TDWG de nivel 3.
- WGSRPD (TDWG, World Geographical Scheme for Recording Plant Distributions): la tabla
  de nivel 4 da el país ISO de cada región. Una región de nivel 3 puede abarcar varios
  países (Austria con Liechtenstein, Borneo), así que WCVP no crea países en LinNeo:
  solo dice si la planta es nativa o introducida donde GBIF ya tiene registros.

Salida (biodiversity_data/wcvp/): wcvp_names.csv, wcvp_distribution.csv (tal cual, separados
por `|`), wgsrpd_l3_iso.csv (l3, iso) y version.txt (Last-Modified del zip, para citar).
"""
import struct
import sys
import zipfile
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from config import DATA  # noqa: E402

WCVP = "https://sftp.kew.org/pub/data-repositories/WCVP/wcvp.zip"
LEVEL4 = "https://raw.githubusercontent.com/tdwg/wgsrpd/master/level4/level4.dbf"
OUT = DATA / "wcvp"
FILES = ("wcvp_names.csv", "wcvp_distribution.csv")
ISO_FIX = {"UK": "GB"}   # la tabla TDWG usa UK; GBIF y LinNeo, GB


def download(url, dest):
    part = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(part, "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    part.replace(dest)
    return r.headers.get("Last-Modified", "")


def dbf_rows(data):
    """Lector mínimo de dBASE III (solo campos de texto, que es lo que trae la tabla)."""
    n, header, size = struct.unpack("<IHH", data[4:12])
    fields, off = [], 32
    while data[off] != 0x0D:
        fields.append((data[off:off + 11].split(b"\0")[0].decode(), data[off + 16]))
        off += 32
    for i in range(n):
        rec, p, row = data[header + i * size: header + (i + 1) * size], 1, {}
        if rec[:1] == b"*":   # borrado
            continue
        for name, length in fields:
            row[name] = rec[p:p + length].decode("latin-1").strip()
            p += length
        yield row


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    zpath = OUT / "wcvp.zip"
    version = download(WCVP, zpath)
    with zipfile.ZipFile(zpath) as z:
        for name in FILES:
            z.extract(name, OUT)
    zpath.unlink()
    (OUT / "version.txt").write_text(f"{WCVP}\nLast-Modified: {version}\n", encoding="utf-8")

    pairs = sorted({(r["Level3_cod"], ISO_FIX.get(r["ISO_Code"], r["ISO_Code"]))
                    for r in dbf_rows(requests.get(LEVEL4, timeout=60).content)
                    if r["Level3_cod"] and len(r["ISO_Code"]) == 2})
    with open(OUT / "wgsrpd_l3_iso.csv", "w", encoding="utf-8", newline="\n") as f:
        f.write("l3,iso\n" + "".join(f"{a},{b}\n" for a, b in pairs))
    print(f"WCVP {version}; {len(pairs)} pares región-país")


if __name__ == "__main__":
    main()
