"""Сторож крона: запускает команду и пишет Дежурному, если она падает — а не молча в лог.

    python -m signals.cron_guard NAME --title "Справки СЧА · сканер" [--grace-min 30] -- cmd args...

Правила (Вадим 11.12.2026: «все логи в бота, защиты от падений и левых уведомлений»):
  • код 0 — норма; код 75 — «предыдущий запуск ещё идёт» (flock -E 75): не тревога и не «починился»,
    но если замок занят дольше HUNG_H часов — тревога «висит»;
  • падение — тревога, только если команда падает дольше grace минут подряд (работе каждые 5 минут
    даём 30: рестарт БД при деплое валит пару запусков и проходит сам — 9 таких трейсов в логе СЧА);
  • тревога не чаще раза в сутки на крон; после тревоги — одно «✅ снова работает».
Вывод команды идёт в stdout как раньше (лог крона), в сообщение — только последние строки.
Сам сторож — stdlib + robots_tg, без БД: он должен работать именно когда БД лежит.
"""
from __future__ import annotations

import argparse
import collections
import json
import subprocess
import sys
import time
from datetime import datetime

from signals import duty

SKIP_RC = 75
HUNG_H = 3      # замок занят дольше — процесс завис


def _state_path(name: str):
    return duty.STATE_DIR / f"guard_{name}.json"


def _load(name: str) -> dict:
    try:
        return json.loads(_state_path(name).read_text())
    except Exception:  # noqa: BLE001
        return {}


def _save(name: str, st: dict) -> None:
    duty.STATE_DIR.mkdir(parents=True, exist_ok=True)
    p = _state_path(name)
    if st:
        p.write_text(json.dumps(st, ensure_ascii=False))
    elif p.exists():
        p.unlink()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("name")
    ap.add_argument("--title", required=True)
    ap.add_argument("--grace-min", type=float, default=0)
    argv = sys.argv[1:]
    if "--" not in argv:
        ap.error("команда после --")
    i = argv.index("--")
    a, cmd = ap.parse_args(argv[:i]), argv[i + 1:]
    if not cmd:
        ap.error("нет команды")

    tail: collections.deque[str] = collections.deque(maxlen=12)
    try:
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        for line in p.stdout:
            sys.stdout.write(line)
            sys.stdout.flush()
            tail.append(line.rstrip())
        rc = p.wait()
    except OSError as e:
        rc, tail = 127, collections.deque([str(e)])

    st = _load(a.name)
    now = time.time()
    if rc == SKIP_RC:
        # прошлый запуск ещё держит замок: не успех и не падение — счёт падений не трогаем,
        # но если замок занят дольше HUNG_H, процесс завис — это тревога
        st.setdefault("busy_since", now)
        busy_h = (now - st["busy_since"]) / 3600
        if busy_h >= HUNG_H and now - st.get("busy_alerted", 0) >= 24 * 3600:
            if duty.notify(f"❌ <b>{duty.esc(a.title)}</b>: прошлый запуск висит уже {busy_h:.0f} ч "
                           f"(замок занят) — новые не стартуют"):
                st["busy_alerted"] = now
        _save(a.name, st)
        return 0
    st.pop("busy_since", None)
    st.pop("busy_alerted", None)
    if rc == 0:
        if st.get("alerted"):
            duty.notify(f"✅ {duty.esc(a.title)} снова работает "
                        f"(падал с {datetime.fromtimestamp(st['since']).strftime('%d.%m %H:%M')} UTC, "
                        f"запусков с ошибкой: {st.get('fails', 0)})", silent=True)
        _save(a.name, {})
        return 0

    st.setdefault("since", now)
    st["fails"] = st.get("fails", 0) + 1
    long_enough = now - st["since"] >= a.grace_min * 60
    if long_enough and now - st.get("alerted", 0) >= 24 * 3600:
        last = "\n".join(tail)[-1500:]
        if duty.notify(f"❌ <b>{duty.esc(a.title)}</b> падает "
                       f"с {datetime.fromtimestamp(st['since']).strftime('%d.%m %H:%M')} UTC "
                       f"(запусков с ошибкой: {st['fails']}, код {rc})\n<pre>{duty.esc(last)}</pre>"):
            st["alerted"] = now   # не дошло — попробуем в следующий запуск
    _save(a.name, st)
    return rc


if __name__ == "__main__":
    sys.exit(main())
