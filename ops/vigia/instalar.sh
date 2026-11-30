#!/usr/bin/env bash
# Instala o actualiza el vigía en frambuesa-yi, desde Aerilate:  bash ops/vigia/instalar.sh
# Necesita que el usuario de la Pi esté en bakery-latidos (agente-setup.sh de 29.Bakery).
set -euo pipefail
cd "$(dirname "$0")"
PI="${1:-frambuesa-yi}"
ssh "$PI" 'mkdir -p ~/.local/bin ~/.config/systemd/user'
scp -q linneo-vigia.sh "$PI":.local/bin/linneo-vigia.sh
scp -q linneo-vigia.service linneo-vigia.timer "$PI":.config/systemd/user/
ssh "$PI" 'chmod 755 ~/.local/bin/linneo-vigia.sh && systemctl --user daemon-reload \
  && systemctl --user enable --now linneo-vigia.timer && systemctl --user start linneo-vigia.service \
  && systemctl --user list-timers linneo-vigia.timer --no-pager'
