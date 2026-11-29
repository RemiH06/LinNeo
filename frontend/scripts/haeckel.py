"""Siluetas de Haeckel por reino (RF-07), de *Kunstformen der Natur* (1904, dominio público).

    python frontend/scripts/haeckel.py [--solo-bajar]

Baja las láminas de Wikimedia Commons (miniatura de 1920 px, con pausa entre una
y otra: Commons responde 429 a ráfagas) a una caché fuera del repo, recorta una
figura de cada una y la guarda en frontend/public/haeckel/<reino>.webp: blanco
con la figura en el alfa, para teñirla por CSS con el pigmento del reino.

La figura no es una mancha plana: el alfa es el trazo del grabado (lo claro en
las láminas de fondo negro, lo oscuro en las de fondo claro), recortado por el
contorno de la figura para que no entren las vecinas. Bacteria, Archaea,
Viruses e incertae sedis no tienen lámina en Kunstformen: van sin silueta.
"""

import sys
import time
import urllib.request
from pathlib import Path

from PIL import Image, ImageChops, ImageDraw, ImageFilter, ImageOps

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "frontend" / "public" / "haeckel"
CACHE = Path.home() / ".cache" / "linneo-haeckel"
UA = {"User-Agent": "LinNeo-fondos/1.0 (script de un solo uso)"}
THUMB = "https://upload.wikimedia.org/wikipedia/commons/thumb/{0}/1920px-{1}"
HEIGHT = 420     # alto final en px (se muestra a ~210 px: 2x para pantallas densas)

# reino: (ruta en Commons, recorte (x0, y0, x1, y1) en la miniatura de 1920 px, fondo)
PLATES = {
    "Fungi": ("e/e6/Haeckel_Basimycetes.jpg", (480, 740, 1480, 2240), "negro"),     # Dictyophora, lámina 63
    "Chromista": ("e/e9/Haeckel_Diatomea.jpg", (560, 680, 1360, 1440), "negro"),     # diatomea, lámina 4
    "Protozoa": ("9/9d/Haeckel_Mycetozoa.jpg", (660, 1020, 1220, 2380), "negro"),    # mixomiceto (sin el suelo, que lo une a los vecinos), lámina 93
    "Plantae": ("4/42/Haeckel_Filicinae.jpg", (80, 600, 1840, 2680), "claro"),       # Platycerium, lámina 92
    "Animalia": ("d/de/Haeckel_Discomedusae_8.jpg", (1060, 1200, 1880, 2620), "claro"),  # medusa 4, lámina 8
}


def download(path):
    CACHE.mkdir(parents=True, exist_ok=True)
    local = CACHE / path.split("/")[-1]
    if not local.exists():
        url = THUMB.format(path, path.split("/")[-1])
        local.write_bytes(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60).read())
        print(f"bajada {local.name}")
        time.sleep(10)
    return local


def nearest_on(mask, x, y, value=255, reach=200):
    """El píxel con `value` más cercano a (x, y), buscando en cuadros crecientes."""
    px = mask.load()
    for r in range(reach):
        for dx in range(-r, r + 1):
            for dy in (-r, r) if abs(dx) != r else range(-r, r + 1):
                u, v = x + dx, y + dy
                if 0 <= u < mask.width and 0 <= v < mask.height and px[u, v] == value:
                    return u, v
    raise SystemExit("no hay figura cerca del centro del recorte")


def figure(src, box, fondo):
    gray = ImageOps.grayscale(Image.open(src)).crop(box)
    trazo = ImageOps.autocontrast(gray if fondo == "negro" else ImageOps.invert(gray), cutoff=1)
    if fondo == "claro":   # el papel no es blanco: se le resta su gris
        trazo = trazo.point(lambda v: max(0, v - 60) * 255 // 195)
    # Pieza: lo que no es fondo, con los trazos cerrados entre sí; de ella, solo lo
    # conectado con el centro del recorte (así no entran las figuras vecinas).
    solido = trazo.point(lambda v: 255 if v > 40 else 0)         .filter(ImageFilter.MaxFilter(7)).filter(ImageFilter.MinFilter(7))
    ImageDraw.floodfill(solido, nearest_on(solido, solido.width // 2, solido.height // 2), 128)
    pieza = solido.point(lambda v: 255 if v == 128 else 0)
    # Sin huecos: el exterior se alcanza desde el borde; lo que no, es la figura.
    marco = Image.new("L", (pieza.width + 2, pieza.height + 2), 0)
    marco.paste(pieza, (1, 1))
    ImageDraw.floodfill(marco, (0, 0), 128)
    figura = marco.crop((1, 1, marco.width - 1, marco.height - 1)).point(lambda v: 0 if v == 128 else 255)
    alpha = ImageChops.multiply(trazo, figura.filter(ImageFilter.GaussianBlur(1))).crop(figura.getbbox())
    w = round(alpha.width * HEIGHT / alpha.height)
    return alpha.resize((w, HEIGHT), Image.Resampling.LANCZOS)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    for kingdom, (path, box, fondo) in PLATES.items():
        src = download(path)
        if "--solo-bajar" in sys.argv or box is None:
            continue
        alpha = figure(src, box, fondo)
        im = Image.new("RGBA", alpha.size, (255, 255, 255, 0))
        im.putalpha(alpha)
        dest = OUT / f"{kingdom.lower()}.webp"
        im.save(dest, "WEBP", quality=70, method=6, alpha_quality=70)
        print(f"{dest.name}: {im.width}x{im.height}, {dest.stat().st_size / 1024:.1f} KB")


if __name__ == "__main__":
    main()
