"""Вселенная эмитентов по ИСТОРИИ торгов, а не по текущему покрытию источника (урок аудита шага 2: без ушедших с биржи
дефолтных и делистингованных результат смещён — «выжившие»).

Что делает (разово, по запросу; без расписаний):
1. ISS: какие акции торговались в режиме TQBR на первый торговый день каждого месяца в периоде → первая и последняя дата.
2. ISS: карточка бумаги — ISIN, тип (обычка/префы/расписка), эмитент (id, название, ИНН).
3. Флаг дефолта ISS (HASDEFAULT — состояние на СЕГОДНЯ, для дат в прошлом не годится, только как подсказка).
4. Отметка, есть ли эмитент в снимке FinanceMarker с МСФО (--fm путь к fm_snapshot.csv).

Запуск: python3 universe.py --from 2019-01 --till 2026-12 --out universe_hist.csv [--fm fm_snapshot.csv] [--cache dir]
Кэш ответов ISS кладётся в --cache, повторный запуск сеть не трогает.
"""
from __future__ import annotations
import argparse, csv, datetime as dt, json, os, subprocess, time

ISS = "https://iss.moex.com/iss"


def get(url, cache):
    key = os.path.join(cache, url.replace(ISS, "").strip("/").replace("/", "_").replace("?", "_").replace("&", "_").replace("=", "-"))
    if os.path.exists(key):
        return json.load(open(key))
    for k in range(4):
        out = subprocess.run(["curl", "-sS", "-m", "40", url], capture_output=True, text=True).stdout
        try:
            d = json.loads(out)
            json.dump(d, open(key, "w"))
            time.sleep(0.25)  # вежливо к ISS
            return d
        except Exception:
            time.sleep(3 * (k + 1))
    raise RuntimeError(f"ISS не ответил: {url}")


def table(d, name):
    t = d[name]
    return [dict(zip(t["columns"], r)) for r in t["data"]]


def traded_on(date, cache):
    """Бумаги TQBR с торгами в этот день (ISS сам сдвигает на ближайший торговый, если выходной — нет: проверяем пусто)."""
    rows, start = [], 0
    while True:
        d = get(f"{ISS}/history/engines/stock/markets/shares/boards/TQBR/securities.json?date={date}&start={start}"
                f"&history.columns=SECID,SHORTNAME,NUMTRADES,TRADEDATE", cache)
        part = table(d, "history")
        rows += part
        cur = table(d, "history.cursor")[0] if d.get("history.cursor") else None
        start += len(part)
        if not part or not cur or start >= cur["TOTAL"]:
            return rows


def first_trading_days(frm, till, cache):
    y, m = map(int, frm.split("-"))
    y2, m2 = map(int, till.split("-"))
    today = dt.date.today()
    while (y, m) <= (y2, m2):
        d = dt.date(y, m, 1)
        for k in range(10):  # первый день месяца с торгами
            day = d + dt.timedelta(days=k)
            if day > today:
                return
            rows = traded_on(day.isoformat(), cache)
            if rows:
                yield day, rows
                break
        m += 1
        if m == 13:
            y, m = y + 1, 1


def card(secid, cache):
    d = get(f"{ISS}/securities/{secid}.json?iss.only=description", cache)
    c = {r["name"]: r["value"] for r in table(d, "description")}
    q = get(f"{ISS}/securities.json?q={secid}&iss.meta=off&securities.columns=secid,emitent_title,emitent_inn,emitent_id", cache)
    for r in table(q, "securities"):
        if r["secid"] == secid:
            c["EMITENT_TITLE"], c["EMITENT_INN"] = r["emitent_title"], r["emitent_inn"]
    return c


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="frm", default="2019-01")
    ap.add_argument("--till", default=dt.date.today().strftime("%Y-%m"))
    ap.add_argument("--out", required=True)
    ap.add_argument("--fm")
    ap.add_argument("--cache", default="iss_cache")
    a = ap.parse_args()
    os.makedirs(a.cache, exist_ok=True)

    seen = {}
    for day, rows in first_trading_days(a.frm, a.till, a.cache):
        for r in rows:
            if not r.get("NUMTRADES"):
                continue
            s = seen.setdefault(r["SECID"], {"secid": r["SECID"], "shortname": r["SHORTNAME"], "first": day, "last": day, "months": 0})
            s["last"], s["months"] = day, s["months"] + 1
        print(day, len(rows), "бумаг всего", len(seen), flush=True)

    fm = set()
    if a.fm:
        for x in csv.DictReader(open(a.fm)):
            if x["standard"] == "МСФО":
                fm.add(x["secid"])

    last_month = max(s["last"] for s in seen.values())
    with open(a.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["secid", "shortname", "isin", "type", "emitter_id", "emitter", "inn", "first_seen", "last_seen",
                    "months", "still_traded", "in_fm_ifrs", "has_default_now"])
        for s in sorted(seen.values(), key=lambda s: s["secid"]):
            c = card(s["secid"], a.cache)
            w.writerow([s["secid"], s["shortname"], c.get("ISIN"), c.get("TYPENAME") or c.get("TYPE"),
                        c.get("EMITTER_ID"), c.get("EMITENT_TITLE") or c.get("NAME"), c.get("EMITENT_INN"),
                        s["first"], s["last"], s["months"], int(s["last"] == last_month), int(s["secid"] in fm), int(str(c.get("HASDEFAULT")) == "1" or str(c.get("HASTECHNICALDEFAULT")) == "1")])
    print("готово:", len(seen), "бумаг →", a.out)


if __name__ == "__main__":
    main()
