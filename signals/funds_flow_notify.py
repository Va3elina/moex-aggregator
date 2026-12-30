"""Рекордные притоки и оттоки «Денег в фондах» → отдельное сообщение на каждый рекорд в @framesignalbot (бот сигналов; из Редакции вернули 06.11.2026) (личка админа).

Модель та же, что у рекордов позиций физлиц (signals/record_notify.py): рекорд — поток, какого не было 3 месяца,
полгода, год, 2, 3, 5 лет или за всё время (окна — оттуда же: window, RANK).

Повторы — своё правило, без паузы 30 дней (Вадим 30.12: приток 45 млрд ₽ за 29.12 промолчал, потому что 04.12 уже был
рекорд с тем же окном): один рекорд — одно сообщение на столбец. Новый день, неделя или месяц с рекордом — сразу; внутри
той же недели или месяца, пока сумма копится, повтор — только если окно стало длиннее («за год» → «за 3 года»).
Совпали горизонты — одно сообщение по старшему, дневной рекорд в нём отдельной строкой.

Всё, что в сообщении, читатель видит на сайте (Вадим 26.10):
  • столбцы — ровно графика притоков-оттоков (api/services/fund_flows: тот же код, что /api/funds/flows, с поправками
    FLOW_REORG_CORRECTIONS); горизонт — таймфрейм графика: день, неделя, месяц (календарные, последний слот может быть
    неполным — так он и нарисован, но рекорд по нему — только при данных за 60% рабочих дней). «За всё время» — период графика «Всё»: с 2020 года, не раньше min_date категории;
  • срезы — категория целиком (все фонды) и каждая её подкатегория, как группы в таблице и выборе фондов на странице
    (состав — load_fund_categories, тот же, что у сайта);
  • ссылка открывает этот срез (?category=…&funds=…), «Притоки-Оттоки» на этом таймфрейме (?tf=) и период, где
    рекорд виден (?period=).
С 18.11 (макет уведомлений) — с цифрами: поток столбика и с чем сравнили; ссылка — кнопкой под сообщением.

Данные фондов приходят с лагом 1–2 дня и обновляются в 09:30/14:30/18:00/19:10 МСК — крон после каждого обновления
(signals/funds_flow_notify.sh). Повторы помнит STATE_DIR/funds_flow_notify.sent.json (срез|сторона|горизонт).

    python3 -m signals.funds_flow_notify --dry-run   # показать, ничего не слать
"""
import os

_url = os.environ.get("DB_URL", "")
if "@db:" in _url:
    os.environ["DB_URL"] = _url.replace("@db:", "@127.0.0.1:")

import argparse  # noqa: E402
import html  # noqa: E402
import json  # noqa: E402
import time  # noqa: E402
import urllib.parse  # noqa: E402
from datetime import date, timedelta  # noqa: E402

import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

from api.services import fund_flows as ff  # noqa: E402
from signals import funds_card, signal_marks  # noqa: E402
from signals.framesignal import SITE, send, send_photo  # noqa: E402
from signals.insights import fresh  # noqa: E402
from signals.record_notify import RANK, window  # noqa: E402

NAME = "funds_flow_notify"
SENT_FILE = os.path.join(fresh.STATE_DIR, f"{NAME}.sent.json")
HORIZONS = {"1d": "за день", "1w": "за неделю", "1m": "за месяц"}
SIDES = {"in": "Приток", "out": "Отток"}
KEEP_SENT_DAYS = 40                   # сколько помнить отправленное: дольше самого длинного столбца (месяц)
MIN_HISTORY_DAYS = 365                # на короткой истории «за всё время» ничего не значит
# подписи групп как в таблице фондов (FundsTable: «Управляемые фонды акций» → «Управляемые фонды»)
SUBCAT_LABEL = {"Управляемые фонды акций": "Управляемые фонды"}
# период графика под окно: у притоков-оттоков на дневном/недельном/месячном ТФ есть 1y, 3y и all
CHART_PERIOD = {"за всё время": "all", "за 5 лет": "all", "за 3 года": "3y", "за 2 года": "3y"}


def mark(w: str) -> str:
    """Значок ступени, как в record_notify (signals/signal_marks, Вадим 18.11)."""
    return signal_marks.mark(w)


def slices(categories: dict) -> list:
    """Срезы страницы: категория целиком и каждая непустая подкатегория (группа в таблице фондов)."""
    out = []
    for cat, conf in categories.items():
        funds = conf["funds"]
        out.append({"cat": cat, "sub": None, "name": f"{conf['name']} · все фонды", "ids": sorted(funds)})
        subs: dict = {}
        for fid, f in funds.items():
            if f.get("subcategory"):
                subs.setdefault(f["subcategory"], []).append(fid)
        for sub, ids in subs.items():
            label = SUBCAT_LABEL.get(sub, sub)
            out.append({"cat": cat, "sub": sub, "name": f"{conf['name']} · {label}", "ids": sorted(ids)})
    return out


def bar_records(bars: list) -> list:
    """Рекорды последнего столбца против всех прежних: [(сторона, окно)]. Приток — максимум потока, отток — максимум
    −поток; дата столбца — его конец (period_end)."""
    if len(bars) < 2:
        return []
    ends = pd.to_datetime([b["period_end"] for b in bars])
    if (ends[-1] - ends[0]).days < MIN_HISTORY_DAYS:
        return []
    v = np.array([b["flow"] for b in bars], dtype=float)
    out = []
    for side, sgn in (("in", 1.0), ("out", -1.0)):
        w = window(sgn * v[:-1], ends[:-1], float(sgn * v[-1]), ends[-1])
        if w:
            out.append((side, w))
    return out


def slot_covered(series: dict, tf: str, end: date) -> bool:
    """Хватает ли данных в календарном слоте, где лежит end (ff.slot_covered: 60% рабочих дней); дни с данными —
    сетка дат среза."""
    if tf == "1d":
        return True
    key = ff.period_key(end, tf)
    have = len({d for rows in series.values() for d, _, _ in rows if ff.period_key(d, tf) == key})
    return ff.slot_covered(have, tf, end)


def _load():
    from sqlalchemy import text
    from api.database import SessionLocal
    cats = ff.load_fund_categories()
    ids = [fid for c in cats.values() for fid in c["funds"]]
    db = SessionLocal()
    try:
        raw = db.execute(text("SELECT fund_id, trade_date, nav, pay FROM fund_data WHERE fund_id = ANY(:ids) "
                              "ORDER BY fund_id, trade_date"), {"ids": ids}).fetchall()
    finally:
        db.close()
    return cats, [(r[0], r[1], None if r[2] is None else float(r[2]), None if r[3] is None else float(r[3]))
                  for r in raw]


def records(cats: dict, raw: list) -> tuple[date | None, list]:
    """Рекорды последних столбцов по всем срезам и горизонтам. День — последний день данных фондов."""
    out, last = [], None
    for s in slices(cats):
        min_date = ff.CATEGORY_INDEX_MAP.get(s["cat"], {}).get("min_date")
        date_from = max(ff.ALL_FROM, date.fromisoformat(min_date)) if min_date else ff.ALL_FROM
        series = ff.fill_series(raw, s["ids"], date_from)
        if not series:
            continue
        corr = ff.corrections(s["cat"], cats[s["cat"]]["funds"], series)
        for tf in HORIZONS:
            bars = ff.slot_flows(series, corr, tf)
            if not bars:
                continue
            end = date.fromisoformat(bars[-1]["period_end"])
            last = end if last is None or end > last else last
            if not slot_covered(series, tf, end):
                continue
            for side, w in bar_records(bars):
                # цифры для повода завода (signals/funds_signal_leads.py): поток столбца и прошлый столбец больше
                sgn = 1 if side == "in" else -1
                v = bars[-1]["flow"]
                prev = next((b for b in reversed(bars[:-1]) if sgn * b["flow"] >= sgn * v), None)
                out.append({**s, "tf": tf, "side": side, "window": w, "day": end, "flow": v, "_bars": bars,
                            "start": bars[-1].get("period_start"),
                            "prev_day": prev and prev["period_end"], "prev_start": prev and prev.get("period_start"),
                            "prev_flow": prev and prev["flow"]})
    return last, out


def chart_url(x: dict) -> str:
    """Диплинк на /funds-money (FundsMoneyPage): раздел, фонды среза, «Притоки-Оттоки» на горизонте рекорда и период,
    где он виден (окна до года — на годе)."""
    p = [("category", x["cat"]), ("funds", ",".join(str(i) for i in x["ids"])), ("tf", x["tf"]),
         ("period", CHART_PERIOD.get(x["window"], "1y"))]
    return f"{SITE}/funds-money?" + urllib.parse.urlencode(p, safe=",")


def bn(v: float) -> str:
    """Поток в млрд ₽ со знаком: «−5,3 млрд ₽»."""
    v = round(v, 1) + 0.0
    return ("+" if v > 0 else "−" if v < 0 else "") + f"{abs(v):.1f}".replace(".", ",") + " млрд ₽"


def message(x: dict) -> str:
    """Макет 18.11: срез; что случилось; цифры — поток столбика и с чем сравнили (прежний рекорд или когда было
    больше)."""
    from signals.signal_history import day_label
    line = f"{SIDES[x['side']]} {HORIZONS[x['tf']]} — рекорд {x['window']}"
    nums = f"{bn(x['flow'])} {HORIZONS[x['tf']]}"
    bars = x.get("_bars") or []
    sgn = 1 if x["side"] == "in" else -1
    if x["window"] == "за всё время" and len(bars) > 1:
        prev = max(bars[:-1], key=lambda b: sgn * b["flow"])
        if sgn * prev["flow"] > 0:
            nums += f" · прежний рекорд {bn(prev['flow'])}, {day_label(prev['period_end'])}"
    elif x.get("prev_day") and x.get("prev_flow") is not None:
        nums += f" · {'больше' if sgn > 0 else 'сильнее'} было {day_label(x['prev_day'])}: {bn(x['prev_flow'])}"
    out = f"{mark(x['window'])}<b>{html.escape(x['name'])}</b>\n{html.escape(line)}\n{html.escape(nums)}"
    # дневной рекорд, свёрнутый в неделю или месяц (senior_only), — своей строкой, иначе его не видно (Вадим 30.12)
    d = next((y for y in x.get("folded", []) if y["tf"] == "1d"), None)
    if d:
        out += "\n" + html.escape(f"в том числе за день {bn(d['flow'])} — рекорд {d['window']}")
    return out


def senior_only(new: list) -> list:
    """Рекорды одного среза и стороны на разных горизонтах в одном прогоне — одно сообщение по старшему (месяц >
    неделя > день); младшие едут в x["folded"], чтобы пометить их отправленными и не прислать следующим прогоном."""
    best: dict = {}
    for x in new:
        k = (x["cat"], x["sub"], x["side"])
        if k not in best or list(HORIZONS).index(x["tf"]) > list(HORIZONS).index(best[k]["tf"]):
            best[k] = x
    for x in new:
        top = best[(x["cat"], x["sub"], x["side"])]
        if x is not top:
            top.setdefault("folded", []).append(x)
    return [x for x in new if x is best[(x["cat"], x["sub"], x["side"])]]


def _key(x: dict) -> str:
    return f"{x['cat']}|{x['sub'] or '*'}|{x['side']}|{x['tf']}"


def _slot(d: date, tf: str):
    """Столбец графика, где лежит день: сам день, ISO-неделя или месяц."""
    return d if tf == "1d" else ff.period_key(d, tf)


def due(x: dict, prev: dict | None) -> bool:
    """Слать ли рекорд: об этом столбце ещё не писали или окно стало длиннее отправленного. prev — запись SENT_FILE по
    тому же срезу, стороне и горизонту."""
    if prev is None or RANK[x["window"]] < prev["rank"]:
        return True
    return _slot(x["day"], x["tf"]) > _slot(date.fromisoformat(prev["day"]), x["tf"])


def _load_sent() -> dict:
    try:
        with open(SENT_FILE, encoding="utf-8") as fh:
            return json.load(fh)
    except FileNotFoundError:
        return {}


def _save_sent(sent: dict, since: str) -> None:
    os.makedirs(fresh.STATE_DIR, exist_ok=True)
    with open(SENT_FILE, "w", encoding="utf-8") as fh:
        json.dump({k: v for k, v in sorted(sent.items()) if v["day"] >= since}, fh, ensure_ascii=False)


def run_once(dry_run: bool = False) -> dict:
    day, recs = records(*_load())
    summary = {"day": str(day) if day else None, "records": len(recs), "new": 0, "sent": 0, "failed": 0}
    if day is None:
        return summary
    sent = _load_sent()
    new = senior_only([x for x in recs if due(x, sent.get(_key(x)))])
    new.sort(key=lambda x: (RANK[x["window"]], x["cat"], x["sub"] or "", list(HORIZONS).index(x["tf"]), x["side"]))
    summary["new"] = len(new)
    delivered = []
    for n, x in enumerate(new):
        msg = message(x)
        # картинка — график сайта со столбиком рекорда (signals/funds_card); не собралась — уходит текст
        png = funds_card.picture("flow_record", x, x["_bars"])
        if dry_run:
            print(msg)
            funds_card.dry(png, f"{NAME}_{n}")
            print()
            delivered.append(x)
            continue
        quiet = signal_marks.silent(x["window"])
        kw = {"bot": "signal", "silent": quiet, "meta": {"type": "funds_flow", "window": x["window"]},
              "chart_url": chart_url(x)}
        if (send_photo(png, msg, NAME, **kw) if png else send(msg, NAME, **kw)):
            summary["sent"] += 1
            delivered.append(x)
            for y in [x] + x.get("folded", []):
                sent[_key(y)] = {"day": y["day"].isoformat(), "rank": RANK[y["window"]]}
        else:
            summary["failed"] += 1
        time.sleep(1.1)                   # лимит Telegram — около сообщения в секунду на чат
    if not dry_run and new:
        _save_sent(sent, (day - timedelta(days=KEEP_SENT_DAYS)).isoformat())
    for x in recs:
        x.pop("_bars", None)              # столбики нужны только картинке — в повод заводу не едут
    summary["leads"] = to_factory(delivered, "record", dry_run)
    return summary


def to_factory(items: list, kind: str, dry_run: bool) -> dict | str:
    """Отправленные сигналы → поводы завода постов (signals/funds_signal_leads.py). Сбой не роняет бота."""
    if not items:
        return {}
    try:
        from signals.funds_signal_leads import submit
        return submit(items, kind, dry_run=dry_run)
    except Exception as e:  # noqa: BLE001 — сигнал уже ушёл, повод — сверху
        print(f"[{NAME}] поводы для завода: {type(e).__name__}: {e}")
        return f"ошибка: {type(e).__name__}"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="показать сообщения, ничего не слать")
    a = ap.parse_args()
    print(f"[{NAME}] {run_once(dry_run=a.dry_run)}")
    # серии притоков-оттоков (signals/funds_flow_streak.py) — тем же кроном, после рекордов; сбой одного не роняет
    # другое
    from signals import funds_flow_streak
    try:
        print(f"[{funds_flow_streak.NAME}] {funds_flow_streak.run_once(dry_run=a.dry_run)}")
    except Exception as e:  # noqa: BLE001
        print(f"[{funds_flow_streak.NAME}] ошибка: {type(e).__name__}: {e}")
        raise
