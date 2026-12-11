"""Автозагрузка «Обзора рисков финансовых рынков» ЦБ (ОРФР) → /cbr-flows. По образцу сканера справок СЧА.

Вадим 11.12.2026: обзор за ноябрь пришёл в канал только после ручной заливки — «парсить сайт ЦБ каждый день,
логи в бота, защиты от падений и левых уведомлений». Ручной режим был с 09.06.2026 (cbr.ru таймаутил с
сервера); 11.12 сайт отвечает за 0,3 с.

Шаги (host-cron, по образцу scha_pipeline):
  1. страница https://cbr.ru/analytics/finstab/orfr/ → самый свежий ORFR_YYYY-M[_YYYY-M].xlsx;
  2. месяц не новее того, что в базе → тишина;
  3. скачать (повторы), сохранить в архив /opt/frame/data/orfr/, проверить, что это xlsx;
  4. залить в оркестраторе: CBR.fetch_orfr_flows --xlsx --expect YYYY-MM --strict — файл пишется в БД,
     только если формат прежний (листы, 7 групп участников, нужный последний месяц, не нули);
  5. почистить кэш API, сверить базу → ✅ Дежурному. Рассылку пользователям и карточки в @framesignalbot
     дальше делают data_release_scan (:17) и cbr_flows_notify (:25) — как при ручной заливке.

Защита от шума (всё — FRAME · Дежурный):
  • сайт ЦБ не открылся — повторы через 30 и 90 с; тревога, только если не открывается больше суток;
  • формат файла изменился — одно сообщение на файл (тот же sha256 завтра не повторяем); ЦБ перевыложит —
    проверим заново;
  • ЦБ не выложил обзор за прошлый месяц к 20-му — одно напоминание на месяц (декабрь не ждём: ЦБ
    выпускает его вместе с январём, ORFR_2025-12_2026-01);
  • ✅ «залито» — один раз на месяц.

    python -m signals.cbr_orfr_scan            # как в кроне
    python -m signals.cbr_orfr_scan --dry-run  # найти и скачать, проверить файл, в БД не писать, Дежурному не слать
    python -m signals.cbr_orfr_scan --dry-run --force   # то же, даже если месяц уже залит (проверка формата)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import requests

from signals import duty

LANDING = "https://cbr.ru/analytics/finstab/orfr/"
FILE_URL = "https://cbr.ru/Collection/Collection/File/{fid}/{name}"
# Только «ORFR_…» сразу после id: старые «charts_ORFR_2023-…» на той же странице — другой формат
PAT = re.compile(r"/Collection/Collection/File/(\d+)/(ORFR_(\d{4})-(\d{1,2})(?:_(\d{4})-(\d{1,2}))?\.xlsx)", re.I)
UA = {"User-Agent": "Mozilla/5.0 (compatible; Frame/1.0)"}
RETRY_SEC = (30, 90)
SITE_ALERT_H = 24
OVERDUE_DAY = 20
ARCHIVE = Path(os.environ.get("ORFR_ARCHIVE", "/opt/frame/data/orfr"))
STATE = duty.STATE_DIR / "cbr_orfr_scan.json"
CONTAINER = "frame-orchestrator-1"
NOM = ["январь", "февраль", "март", "апрель", "май", "июнь", "июль", "август", "сентябрь", "октябрь",
       "ноябрь", "декабрь"]
SITE = "https://framedata.ru"


def log(msg: str) -> None:
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} {msg}", flush=True)


def month_ru(ym: str) -> str:
    y, m = ym.split("-")
    return f"{NOM[int(m) - 1]} {y}"


def load_state() -> dict:
    try:
        return json.loads(STATE.read_text())
    except Exception:  # noqa: BLE001
        return {}


def save_state(st: dict) -> None:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps(st, ensure_ascii=False, indent=1))


def get(url: str, timeout: int) -> requests.Response:
    """GET с повторами: разовый сбой cbr.ru не должен будить Вадима."""
    for i in range(len(RETRY_SEC) + 1):
        try:
            r = requests.get(url, timeout=timeout, headers=UA)
            r.raise_for_status()
            return r
        except Exception as e:  # noqa: BLE001
            if i == len(RETRY_SEC):
                raise
            log(f"{url}: {e}; повтор через {RETRY_SEC[i]} с")
            time.sleep(RETRY_SEC[i])
    raise AssertionError


def newest_release(page: str) -> dict | None:
    best = None
    for fid, name, y1, m1, y2, m2 in PAT.findall(page):
        y, m = (int(y2), int(m2)) if y2 else (int(y1), int(m1))   # объединённый выпуск — по второй дате
        cand = dict(fid=fid, name=name, month=f"{y}-{m:02d}", url=FILE_URL.format(fid=fid, name=name))
        if best is None or cand["month"] > best["month"]:
            best = cand
    return best


def psql(sql: str) -> str:
    r = subprocess.run(["docker", "exec", "frame-db-1", "psql", "-U", "postgres", "-d", "moex_db", "-tAc", sql],
                       capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        raise RuntimeError(f"psql: {r.stderr.strip()[:300]}")
    return r.stdout.strip()


def db_month() -> str | None:
    """Последний месяц в базе — по акциям и ОФЗ (берём младший: месяц залит, только если есть у обоих)."""
    out = psql("SELECT to_char(min(m), 'YYYY-MM') FROM (SELECT max(period_end_date) m FROM cbr_flows "
               "WHERE period_kind = 'month' AND instrument_type IN ('stocks', 'ofz') GROUP BY instrument_type) t")
    return out or None


def prev_month(d: date) -> str:
    y, m = (d.year, d.month - 1) if d.month > 1 else (d.year - 1, 12)
    return f"{y}-{m:02d}"


def check_overdue(have: str | None, today: date) -> None:
    want = prev_month(today)
    if today.day < OVERDUE_DAY or (have and have >= want) or want.endswith("-12"):
        return
    duty.first(f"orfr:overdue:{want}",
               f"⏳ Потоки капитала: ЦБ ещё не выложил обзор рисков за {month_ru(want)} "
               f"(обычно выходит до 12-го). В базе последний — {month_ru(have) if have else 'нет'}.\n"
               f'<a href="{LANDING}">страница ЦБ</a>')


def site_down(st: dict, e: Exception) -> None:
    st.setdefault("site_fail_since", time.time())
    hours = (time.time() - st["site_fail_since"]) / 3600
    log(f"сайт ЦБ: {e} (не открывается {hours:.1f} ч)")
    if hours >= SITE_ALERT_H:
        duty.once("orfr:site", f"⚠️ Потоки капитала: сайт ЦБ не открывается с сервера уже {hours:.0f} ч — "
                               f"обзор рисков не проверить.\n{duty.esc(str(e)[:200])}")


def clear_cache() -> None:
    sh = ('PW=$(docker exec $(docker ps -q -f label=com.docker.compose.service=api | head -1) printenv REDIS_URL '
          '| sed -E "s#.*://:([^@]+)@.*#\\1#"); '
          'docker exec -e REDISCLI_AUTH="$PW" frame-redis-1 redis-cli --scan --pattern "cbr_flows:*" '
          '| xargs -r docker exec -e REDISCLI_AUTH="$PW" frame-redis-1 redis-cli del')
    r = subprocess.run(["bash", "-c", sh], capture_output=True, text=True, timeout=60)
    log(f"кэш cbr_flows:* — {r.stdout.strip() or 'ключей не было'} {r.stderr.strip()[:200]}")


def ingest(path: Path, month: str, dry: bool) -> tuple[int, str]:
    inside = f"/tmp/{path.name.split('__')[0]}.xlsx"     # имя файла → source_file в базе (ORFR_2026-11)
    subprocess.run(["docker", "cp", str(path), f"{CONTAINER}:{inside}"], check=True, timeout=60)
    cmd = ["docker", "exec", CONTAINER, "python3", "-m", "CBR.fetch_orfr_flows", "--xlsx", inside,
           "--expect", month, "--strict"] + (["--dry-run"] if dry else [])
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    out = (r.stdout + r.stderr).strip()
    for line in out.splitlines()[-15:]:
        log(f"  | {line}")
    return r.returncode, out


def run(dry: bool, force: bool = False) -> int:
    st = load_state()
    today = datetime.now(timezone.utc).date()
    try:
        page = get(LANDING, timeout=30).text
        rel = newest_release(page)
        if not rel:
            raise RuntimeError("на странице не нашлось ни одного файла ORFR_*.xlsx — ЦБ мог поменять страницу")
    except Exception as e:  # noqa: BLE001
        site_down(st, e)
        save_state(st)
        return 0
    if st.pop("site_fail_since", None):
        duty.forget("orfr:site")

    have = db_month()
    log(f"на сайте ЦБ: {rel['name']} ({rel['month']}), в базе: {have}")
    if have and rel["month"] <= have and not force:
        check_overdue(have, today)
        save_state(st)
        return 0

    try:
        body = get(rel["url"], timeout=120).content
        if not body.startswith(b"PK") or len(body) < 50_000:
            raise RuntimeError(f"скачалось не то: {len(body)} байт, начало {body[:20]!r}")
    except Exception as e:  # noqa: BLE001
        log(f"скачивание: {e}")
        if not dry:
            duty.once(f"orfr:download:{rel['name']}",
                      f"⚠️ Потоки капитала: ЦБ выложил обзор за {month_ru(rel['month'])}, но файл не скачался — "
                      f"попробую в следующий запуск.\n{duty.esc(str(e)[:200])}")
        return 0

    sha = hashlib.sha256(body).hexdigest()
    if sha == st.get("bad_sha") and not dry:
        log("этот же файл уже не прошёл проверку — ждём, пока ЦБ перевыложит, или ручную правку фетчера")
        return 0
    ARCHIVE.mkdir(parents=True, exist_ok=True)
    path = ARCHIVE / f"{rel['name'].rsplit('.', 1)[0]}__{sha[:8]}.xlsx"
    path.write_bytes(body)
    log(f"скачано {len(body) // 1024} КБ → {path}")

    rc, out = ingest(path, rel["month"], dry)
    if dry:
        log(f"проверка (dry-run): код {rc}")
        return 0
    if rc == 3:
        problems = [ln.split("STRICT: ", 1)[1] for ln in out.splitlines() if "STRICT: " in ln]
        st["bad_sha"] = sha
        save_state(st)
        duty.notify(f"⚠️ <b>Потоки капитала · {month_ru(rel['month'])}</b>: ЦБ выложил обзор, но формат файла "
                    f"изменился — в базу НЕ залито, сайт показывает прошлый месяц.\n"
                    + "\n".join(f"• {duty.esc(p)}" for p in problems[:6])
                    + f'\n<a href="{rel["url"]}">файл ЦБ</a> · архив: <code>{path}</code>\n'
                      f"Нужна правка CBR/fetch_orfr_flows.py (скилл moex-cbr-flows).")
        return 0
    if rc != 0:
        duty.once(f"orfr:ingest:{rel['name']}",
                  f"❌ Потоки капитала · {month_ru(rel['month'])}: файл скачан, но заливка упала (код {rc}). "
                  f"Повторю в следующий запуск.\n<pre>{duty.esc(out[-800:])}</pre>", every_h=12)
        return 0

    clear_cache()
    now_have = db_month()
    if now_have != rel["month"]:
        duty.once(f"orfr:verify:{rel['month']}",
                  f"❌ Потоки капитала: заливка за {month_ru(rel['month'])} прошла без ошибок, но в базе "
                  f"последний месяц {now_have}. Нужно смотреть руками.")
        return 0
    st.pop("bad_sha", None)
    st.setdefault("loaded", {})[rel["month"]] = {"file": rel["name"], "sha": sha, "at": time.time()}
    save_state(st)
    rows = psql(f"SELECT instrument_type || ' ' || count(*) FROM cbr_flows WHERE source_file = "
                f"'{rel['name'].rsplit('.', 1)[0]}' GROUP BY 1 ORDER BY 1").replace("\n", ", ")
    duty.first(f"orfr:loaded:{rel['month']}",
               f"✅ <b>Потоки капитала · {month_ru(rel['month'])}</b> — обзор ЦБ залит автоматически "
               f"(строк: {duty.esc(rows)}).\nКарточки в @framesignalbot и рассылка уйдут в течение часа. "
               f'<a href="{SITE}/cbr-flows">сайт</a>', silent=True)
    log(f"залито: {rel['month']}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true", help="проверить свежий файл, даже если месяц уже в базе (только с --dry-run)")
    a = ap.parse_args()
    if a.force and not a.dry_run:
        ap.error("--force только вместе с --dry-run")
    if a.dry_run:
        os.environ["DUTY_DRY"] = "1"
        duty.DRY = True
    return run(a.dry_run, a.force)


if __name__ == "__main__":
    sys.exit(main())
