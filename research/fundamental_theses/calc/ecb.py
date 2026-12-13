"""Ставки ЕЦБ и кривая доходности еврозоны из официального API ЕЦБ (ECB Data Portal, бесплатно, без ключа).

Запуск разово:  python3 ecb.py --out de/macro      (повторный запуск дописывает только новое — готово к расписанию,
                                                     но расписание не ставим без прямой просьбы)
Ряды:
  dfr  — Deposit Facility Rate: под сколько банки держат лишние деньги в ЕЦБ (с 2019 — главный ориентир);
  mro  — Main Refinancing Operations: под сколько ЕЦБ даёт банкам деньги на неделю;
  yc5 / yc10 — доходность 5- и 10-летних гособлигаций еврозоны с рейтингом AAA (кривая ЕЦБ, ежедневно с 2004):
         ближе всего к тому, под сколько компания с хорошим рейтингом занимает на 5–10 лет (плюс её спред).
DFR/MRO меняются только на заседаниях (≈ 8 раз в год), кривая — каждый рабочий день.
"""
import argparse
import csv
import io
import os
import urllib.request

API = "https://data-api.ecb.europa.eu/service/data/"
SERIES = {
    "dfr": "FM/D.U2.EUR.4F.KR.DFR.LEV",
    "mro": "FM/D.U2.EUR.4F.KR.MRR_FR.LEV",
    "yc5": "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_5Y",
    "yc10": "YC/B.U2.EUR.4F.G_N_A.SV_C_YM.SR_10Y",
}


def fetch(key, start=None):
    url = API + key + "?format=csvdata&detail=dataonly" + (f"&startPeriod={start}" if start else "")
    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "research-script"}), timeout=60) as r:
        rows = list(csv.DictReader(io.StringIO(r.read().decode())))
    return [(x["TIME_PERIOD"], float(x["OBS_VALUE"])) for x in rows if x.get("OBS_VALUE")]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    for name, key in SERIES.items():
        path = os.path.join(a.out, f"{name}.csv")
        have = {}
        if os.path.exists(path):
            have = {r["date"]: float(r["value"]) for r in csv.DictReader(open(path))}
        start = max(have) if have else None
        for d, v in fetch(key, start):
            have[d] = v
        with open(path, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["date", "value"])
            w.writerows(sorted(have.items()))
        ds = sorted(have)
        print(f"{name}: {len(ds)} точек, {ds[0]} … {ds[-1]} = {have[ds[-1]]}")


if __name__ == "__main__":
    main()
