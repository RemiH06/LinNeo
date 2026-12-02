"""Mide el RAG (S8, RF-07) contra rag_preguntas.json: meta >= 15 de 20.

Contra el grafo real y Wicker (no es una prueba unitaria: no corre con `unittest discover`).

    cd backend && NEO4J_URI=bolt://localhost:7687 WICKER_URL=... WICKER_KEY=... \
        python tests/eval_rag.py [ids...]

Una pregunta pasa si cita todas las fichas esperadas, la respuesta dice cada texto esperado
(alternativas con `|`, sin distinguir mayúsculas ni acentos) y, si se espera "ninguno",
responde que no lo encontró. Se guarda cada respuesta en rag_resultados.jsonl para revisarla.
"""
import json
import logging
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from app import db, queries, rag  # noqa: E402

HERE = Path(__file__).resolve().parent
logging.getLogger("neo4j").setLevel(logging.ERROR)   # avisos de propiedades que aún no existen


def check(q, r):
    want, why = q["espera"], []
    cited = {c["key"] for c in r["citations"]}
    if want.get("ninguno"):
        if not r["not_found"]:
            why.append("debía decir que no lo sabe")
        return why
    if r["not_found"]:
        why.append("dijo no encontrado")
    missing = set(want.get("cita", [])) - cited
    if missing:
        why.append(f"no cita {sorted(missing)}")
    text = queries.fold(r["answer"])
    for alt in want.get("dice", []):
        if not any(re.search(re.escape(queries.fold(a)), text) for a in alt.split("|")):
            why.append(f"no dice {alt!r}")
    return why


def main():
    if not rag.ENABLED:
        sys.exit("faltan WICKER_URL y WICKER_KEY")
    only = {int(x) for x in sys.argv[1:]}
    qs = [q for q in json.loads((HERE / "rag_preguntas.json").read_text(encoding="utf-8"))["preguntas"]
          if not only or q["id"] in only]
    db.connect()
    ok = 0
    with open(HERE / "rag_resultados.jsonl", "w", encoding="utf-8") as out:
        for q in qs:
            r = rag.ask(q["pregunta"])
            why = check(q, r)
            ok += not why
            out.write(json.dumps({"id": q["id"], "pregunta": q["pregunta"], "fallas": why, **r},
                                 ensure_ascii=False) + "\n")
            mark = "OK   " if not why else "FALLA"
            print(f"{mark} {q['id']:>2} ({r['seconds']} s) {q['pregunta']}\n      {r['answer'][:220]}"
                  + (f"\n      {'; '.join(why)}" if why else ""), flush=True)
    print(f"\n{ok} de {len(qs)} (meta: 15 de las 20 de biología y las 4 fuera de tema rechazadas)")
    db.close()


if __name__ == "__main__":
    main()
