"""Página local para etiquetar los tríos extraídos (RF-06): un clic por trío, con la cita y el texto.

    python pipeline/llm/etiquetar.py [--modelo principal] [--version v2]   # http://127.0.0.1:8038

Lee extraido-<modelo>-<versión>.jsonl y muestra.jsonl de biodiversity_data/llm/ y guarda cada
respuesta en etiquetas.csv al momento (temporal + rename), con la misma llave que usa
`extract_sample.py medir`. Un trío que ya tenía etiqueta (de otra versión del prompt) la conserva.
Solo escucha en loopback; en Pixilate, túnel: ssh -N -L 8038:localhost:8038 pixilate.
"""
import argparse
import csv
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from extract_sample import LABELS, label_key, load_trios, read_labels

PORT = 8038
PAGE = Path(__file__).with_name("etiquetar.html")
FIELDS = ["id", "especie", "sujeto", "tipo", "objeto", "objeto_casa", "sujeto_es_la_especie",
          "cita", "correcto"]
lock = threading.Lock()


def load_items(model, version):
    labels = read_labels()
    items = []
    for text_id, x, doc in load_trios(model, version)[1]:
        prev = labels.get(label_key(text_id, x["subject"], x["type"], x["object"]), {})
        items.append({"id": text_id, "especie": doc["name"], "texto": doc["text"],
                      "sujeto": x["subject"], "tipo": x["type"], "objeto": x["object"],
                      "cita": x["quote"], "correcto": prev.get("correcto", "")})
    return items


def save_label(item):
    with lock:
        labels = read_labels()
        key = label_key(item["id"], item["sujeto"], item["tipo"], item["objeto"])
        row = labels.get(key) or {f: "" for f in FIELDS}
        row.update({k: str(item[k]) for k in ("id", "especie", "sujeto", "tipo", "objeto", "cita")
                    if not row.get(k)})
        row["correcto"] = item["correcto"]
        labels[key] = row
        fields = FIELDS + [f for f in next(iter(labels.values())) if f not in FIELDS]
        tmp = LABELS.with_suffix(".tmp")
        with open(tmp, "w", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            w.writerows(sorted(labels.values(), key=lambda r: int(r["id"])))
        os.replace(tmp, LABELS)


def handler(items):
    class Handler(BaseHTTPRequestHandler):
        def send(self, code, body, ctype):
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/":
                self.send(200, PAGE.read_text(encoding="utf-8"), "text/html; charset=utf-8")
            elif self.path == "/items":
                self.send(200, json.dumps(items, ensure_ascii=False), "application/json")
            else:
                self.send(404, "no", "text/plain")

        def do_POST(self):
            if self.path != "/label":
                return self.send(404, "no", "text/plain")
            try:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                i = int(body["index"])
                if body["correcto"] not in ("0", "1", ""):
                    raise ValueError
            except (KeyError, ValueError, TypeError):
                return self.send(400, "petición mal formada", "text/plain")
            if not 0 <= i < len(items):
                return self.send(400, "índice fuera de rango", "text/plain")
            # El mismo trío puede salir dos veces del mismo texto (con otra cita): una sola etiqueta.
            key = label_key(items[i]["id"], items[i]["sujeto"], items[i]["tipo"], items[i]["objeto"])
            same = [j for j, x in enumerate(items)
                    if label_key(x["id"], x["sujeto"], x["tipo"], x["objeto"]) == key]
            for j in same:
                items[j]["correcto"] = body["correcto"]
            save_label(items[i])
            self.send(200, json.dumps({"same": same}), "application/json")

        def log_message(self, *args):
            pass

    return Handler


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--modelo", default="principal")
    p.add_argument("--version", default="v2", help="v1 = la extracción de S8")
    a = p.parse_args()
    items = load_items(a.modelo, a.version)
    pending = sum(not x["correcto"] for x in items)
    print(f"{len(items)} tríos, {pending} sin etiquetar: http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("127.0.0.1", PORT), handler(items)).serve_forever()


if __name__ == "__main__":
    main()
