#!/bin/bash
# Конвейер справок о СЧА с сайтов УК (см. signals/scha_pipeline.py).
#   10 16 * * *  /bin/bash /opt/frame/signals/scha_pipeline.sh scan >> /opt/frame/logs/scha_pipeline.log 2>&1
#   */5 * * * *  /bin/bash /opt/frame/signals/scha_pipeline.sh work >> /opt/frame/logs/scha_pipeline.log 2>&1
# SCHA_AUTO_IMPORT=1 в .env — заливать зелёные; без него — режим отчёта.
# Падение процесса → Дежурному через cron_guard: сканер — сразу, работа (*/5) — если падает дольше 30 мин
# (рестарт БД при деплое валит пару запусков и проходит сам). «Прошлый запуск ещё идёт» — код 75, не тревога.
set -eu
cd /opt/frame
case "$1" in scan) GRACE=0 ;; *) GRACE=30 ;; esac
exec /opt/frame/signals/.venv/bin/python -m signals.cron_guard "scha_$1" --title "Справки СЧА · $1" \
    --grace-min "$GRACE" -- flock -n -E 75 "/tmp/scha_pipeline_$1.lock" \
    /opt/frame/signals/.venv/bin/python -m signals.scha_pipeline "$@"
