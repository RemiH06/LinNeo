"""Texturas de fondo (RF-07), pre-renderizadas en grises y teñidas por CSS.

    python frontend/scripts/texturas.py

Salen a frontend/public/textures/ como WebP blanco con la textura en el alfa:
el CSS las usa de máscara sobre una capa del pigmento del reino, así un solo
archivo sirve para los nueve reinos.

- papel.webp (día): manchas de papel viejo (foxing) con `clouds` de Proun
  (43.Proun/proun/ops/stain.py) sobre un velo tenue. Va a pantalla completa.
  (Probé fibra fina por píxel: no comprime, 260 KB.)
- cianotipo.webp (noche): grano de cianotipo, mosaico de 384 px sin costuras
  (ruido por píxel con un desenfoque circular, que se envuelve en los bordes).

Semillas fijas: el mismo script da los mismos bytes de textura.
"""

import random
import sys
from pathlib import Path

from PIL import Image, ImageChops, ImageFilter, ImageOps

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT.parent / "43.Proun"))
from proun.ops.stain import clouds  # noqa: E402

OUT = ROOT / "frontend" / "public" / "textures"
LIMIT = 60 * 1024  # RF-07: menos de 60 KB por textura


def save(alpha: Image.Image, name: str, quality: int):
    im = Image.new("RGBA", alpha.size, (255, 255, 255, 0))
    im.putalpha(alpha)
    path = OUT / name
    im.save(path, "WEBP", quality=quality, method=6, alpha_quality=quality)
    size = path.stat().st_size
    print(f"{name}: {alpha.size[0]}x{alpha.size[1]}, {size / 1024:.1f} KB")
    if size > LIMIT:
        raise SystemExit(f"{name} pasa de 60 KB")


def percentile(im, q):
    hist, acc = im.histogram(), 0
    for v, n in enumerate(hist):
        acc += n
        if acc >= q * im.size[0] * im.size[1]:
            return v
    return 255


def papel():
    size = (900, 900)   # nubes suaves: agrandadas a pantalla completa no pierden nada
    rng = random.Random(1758)  # año del Systema Naturae, 10.ª edición

    # Una octava por llamada y la mezcla aquí: `clouds` suma octavas con
    # ImageChops.add, que satura en 255, y deja mesetas planas (rango 11–136).
    def nube(scale):
        return clouds(size, {"scale": scale, "octaves": 1}, rng)

    nubes = ImageOps.autocontrast(Image.blend(Image.blend(nube(0.07), nube(0.035), 0.4), nube(0.015), 0.25))
    cut = percentile(nubes, 0.94)   # solo el 6 % más alto: puntos sueltos de foxing
    manchas = nubes.point(lambda v: 0 if v < cut else min(255, round((v - cut) * 255 / max(1, 255 - cut) * 1.5)))
    velo = ImageOps.autocontrast(Image.blend(nube(0.6), nube(0.3), 0.4)).point(lambda v: v // 5)
    save(ImageChops.add(manchas, velo), "papel.webp", quality=60)


def cianotipo():
    n = 384
    rng = random.Random(1842)  # Herschel inventa el cianotipo
    ruido = Image.frombytes("L", (n, n), rng.randbytes(n * n))
    # Desenfoque sin costuras: se desenfoca un mosaico de 3x3 y se toma el centro.
    big = Image.new("L", (3 * n, 3 * n))
    for i in range(3):
        for j in range(3):
            big.paste(ruido, (i * n, j * n))
    grano = big.filter(ImageFilter.GaussianBlur(0.8)).crop((n, n, 2 * n, 2 * n))
    alpha = grano.point(lambda v: 0 if v < 150 else min(255, (v - 150) * 4))
    save(alpha, "cianotipo.webp", quality=45)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    papel()
    cianotipo()
