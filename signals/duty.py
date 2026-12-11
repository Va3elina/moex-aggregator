"""Сообщения в FRAME · Дежурный (@frameadminbot) с защитой от шума — для кронов без своей БД-таблицы.

    from signals import duty
    duty.notify("текст")                         # сразу
    duty.once("ключ", "текст", every_h=24)       # не чаще раза в every_h часов на ключ
    duty.first("ключ", "текст")                  # один раз навсегда

Состояние ключей — JSON в STATE_DIR (как у *_notify.state.json). Только stdlib + robots_tg: годится и
для сторожа кронов (cron_guard), которому нельзя зависеть от БД — она как раз может лежать.
"""
from __future__ import annotations

import html
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STATE_DIR = Path(os.environ.get("SCAN_STATE_DIR", "/opt/frame/data/scan_state"))
KEYS_FILE = STATE_DIR / "duty_keys.json"
DRY = os.environ.get("DUTY_DRY") == "1"     # печатать вместо отправки (ручные проверки)


def esc(s) -> str:
    return html.escape(str(s), quote=False)


def _tg():
    for d in (Path("/opt/robot-notify"), ROOT / "research" / "robots_tg"):
        if (d / "robots_tg.py").exists():
            sys.path.insert(0, str(d))
            break
    import robots_tg
    getattr(robots_tg, "use_duty_bot", lambda: None)()
    return robots_tg


def notify(text: str, silent: bool = False) -> bool:
    if DRY:
        print(f"[duty dry] {text}")
        return True
    try:
        return _tg().send(text, silent=silent) is not None
    except Exception as e:  # noqa: BLE001 — сообщение не должно ронять сам крон
        print(f"[duty] не отправилось: {e}", file=sys.stderr)
        return False


def _load() -> dict:
    try:
        return json.loads(KEYS_FILE.read_text())
    except Exception:  # noqa: BLE001
        return {}


def _save(d: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = KEYS_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(d, ensure_ascii=False, indent=1))
    tmp.replace(KEYS_FILE)


def once(key: str, text: str, every_h: float = 24, silent: bool = False) -> bool:
    """Не чаще раза в every_h часов на ключ. True — отправили."""
    d = _load()
    if key in d and time.time() - d[key] < every_h * 3600:
        return False
    if notify(text, silent=silent):
        d[key] = time.time()
        _save(d)
        return True
    return False


def first(key: str, text: str, silent: bool = False) -> bool:
    return once(key, text, every_h=1e9, silent=silent)


def forget(key: str) -> None:
    d = _load()
    if d.pop(key, None) is not None:
        _save(d)
