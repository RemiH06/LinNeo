#!/usr/bin/env bash
# Vigía de linneo.remlam.dev (RNF-03). Corre en frambuesa-yi cada 5 min (linneo-vigia.timer);
# el agente de Bakery lee su latido y avisa por ntfy (tema `bakery`) al caer y al volver.
# Revisa lo que ve una persona: la portada, la API y una ficha. Un tropiezo suelto (Cloudflare,
# un reinicio de la API) no avisa: antes de fallar repite una vez tras 20 s.
set -uo pipefail
SITIO="${LINNEO_SITIO:-https://linneo.remlam.dev}"
UA="LinNeo-vigia/1.0 (frambuesa-yi)"

revisar() {
  local cuerpo
  cuerpo=$(curl -fsS -A "$UA" --max-time 15 "$SITIO/") || { echo "portada no responde"; return 1; }
  grep -q '<div id="root">' <<<"$cuerpo" || { echo "portada sin la app"; return 1; }
  cuerpo=$(curl -fsS -A "$UA" --max-time 15 "$SITIO/api/") || { echo "API no responde"; return 1; }
  grep -q '"status":"ok"' <<<"$cuerpo" || { echo "API sin status ok"; return 1; }
  curl -fsS -A "$UA" --max-time 20 -o /dev/null "$SITIO/api/species/5219426" || { echo "ficha del jaguar falla"; return 1; }
  echo "ok $(grep -o '"version":"[^"]*"' <<<"$cuerpo")"
}

if ! msg=$(revisar); then
  sleep 20
  msg=$(revisar) || { echo "$msg"; exit 1; }
fi
echo "$msg"
