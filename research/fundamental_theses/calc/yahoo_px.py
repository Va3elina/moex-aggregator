"""Дневные цены из Yahoo (разово; повторный запуск перезаписывает целиком — история короткая).

python3 yahoo_px.py --out de/macro/px TICKER[=имя] ...

⚠ Yahoo — не первоисточник: у VNA.DE до 02.05.2022 найден лишний множитель 0,846 (аудит 13.12.2026).
Индексы и ETF сверять хотя бы по 2–3 датам с официальным источником перед выводами.
"""
import argparse
import csv
import datetime as dt
import json
import os
import urllib.request


def fetch(t):
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{t}?period1=0&period2=9999999999&interval=1d&events=div,split"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    j = json.load(urllib.request.urlopen(req, timeout=60))["chart"]["result"][0]
    q = j["indicators"]["quote"][0]
    adj = j["indicators"].get("adjclose", [{}])[0].get("adjclose") or q["close"]
    out = []
    for ts, c, a in zip(j["timestamp"], q["close"], adj):
        if c is not None:
            out.append((dt.datetime.utcfromtimestamp(ts).strftime("%Y-%m-%d"), c, a))
    return j["meta"].get("longName") or j["meta"].get("shortName") or t, out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("tickers", nargs="+")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    for spec in a.tickers:
        t, _, name = spec.partition("=")
        try:
            long, rows = fetch(t)
        except Exception as e:  # noqa: BLE001
            print(f"{t}: ошибка {e}")
            continue
        with open(os.path.join(a.out, f"{name or t}.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["date", "close", "adjclose"])
            w.writerows(rows)
        print(f"{t} ({long}): {len(rows)} дней, {rows[0][0]} … {rows[-1][0]} = {rows[-1][1]:.2f}")


if __name__ == "__main__":
    main()
