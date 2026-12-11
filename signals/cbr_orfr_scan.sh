#!/bin/bash
# Автозагрузка обзора рисков ЦБ (ОРФР) → /cbr-flows (см. signals/cbr_orfr_scan.py). Сбои — Дежурному через cron_guard.
#   40 7,11,15 * * * /bin/bash /opt/frame/signals/cbr_orfr_scan.sh >> /opt/frame/logs/cbr_orfr_scan.log 2>&1
# Ручная проверка формата свежего файла без записи: cbr_orfr_scan.sh --dry-run --force
set -eu
cd /opt/frame
mkdir -p /opt/frame/data/scan_state
exec /opt/frame/signals/.venv/bin/python -m signals.cron_guard cbr_orfr_scan --title "Потоки капитала · сканер ЦБ" \
    --grace-min 0 -- flock -n -E 75 /opt/frame/data/scan_state/cbr_orfr_scan.lock \
    /opt/frame/signals/.venv/bin/python -m signals.cbr_orfr_scan "$@"
