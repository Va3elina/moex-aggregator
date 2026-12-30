"""Метрики арендодателя по склеенным рядам + цена на дату публикации и через 12 мес.

python3 de_metrics.py --db de/fundamentals.db --company VNA --series series_first.csv --px px_fixed.csv \
    --ipo 2013-07-11 --out metrics.csv

Все потоки — за 12 мес. (LTM), баланс — на дату. Цена — первая торговая дата ПОСЛЕ публикации (отчёт часто
выходит до открытия, но день публикации считаем недоступным: консервативно).
"""
import argparse
import bisect
import csv
import sqlite3
from collections import defaultdict


def addm(d, m):
    y, mo, dd = map(int, d.split("-"))
    mo += m
    y += (mo - 1) // 12
    mo = (mo - 1) % 12 + 1
    return f"{y:04d}-{mo:02d}-{min(dd, 28):02d}"


def main():
    ap = argparse.ArgumentParser()
    for k in ("db", "company", "series", "px", "ipo", "out"):
        ap.add_argument("--" + k, required=True)
    a = ap.parse_args()
    S, PUB = defaultdict(dict), {}
    for r in csv.DictReader(open(a.series)):
        if r["kind"] == "flow":
            if r["ltm"]:
                S[r["date"]][r["field"]] = float(r["ltm"])
        else:
            S[r["date"]][r["field"]] = float(r["ytd"])
        PUB[r["date"]] = min(PUB.get(r["date"], "9999"), r["pub"])
    con = sqlite3.connect(a.db)
    for f, st, en, ins, v in con.execute(
            "select field,start,end,instant,value from facts where company=? and field like 'co_%' and own=1", (a.company,)):
        S[ins or en][f] = v
    px = [(r["date"], float(r["adjclose"]), float(r["close"])) for r in csv.DictReader(open(a.px))]
    dates = [p[0] for p in px]

    def price(d):
        if d < a.ipo:
            return None
        i = bisect.bisect_right(dates, d)
        return px[i] if i < len(px) else None

    out = []
    for d in sorted(S):
        g = S[d]
        ld, cd, cash = g.get("long_term_debt"), g.get("current_debt"), g.get("cash_and_equiv")
        nd = (ld or 0) + (cd or 0) - (cash or 0) if ld is not None else None
        ip, ri, ci, cfo = g.get("investment_property"), g.get("rental_income"), g.get("cash_paid_for_interest"), g.get("cfo")
        pub = PUB.get(d, "")
        p0 = price(pub) if pub else None
        p12 = price(addm(pub, 12)) if pub and p0 else None
        nta = g.get("co_nta_per_share")
        out.append(dict(
            date=d, pub=pub, rent_ltm=ri, int_paid_ltm=ci, int_to_rent=ci / ri if ci and ri else None,
            cfo_ltm=cfo, icr_cash=(cfo + ci) / ci if cfo and ci else None, net_debt=nd, inv_prop=ip,
            ltv_calc=nd / ip if nd and ip else None, ltv_co=g.get("co_ltv"), equity=g.get("equity"),
            fv_change_ltm=g.get("fair_value_change"), earn_ltm=g.get("earnings"), nta=nta,
            short_debt_share=cd / (cd + ld) if cd is not None and ld else None,
            px=p0[2] if p0 else None, px_to_nta=p0[2] / nta if p0 and nta and pub >= "2022-05-02" else None,
            ret12=(p12[1] / p0[1] - 1) if p0 and p12 else None))
    w = csv.DictWriter(open(a.out, "w", newline=""), fieldnames=list(out[0].keys()))
    w.writeheader()
    w.writerows(out)
    print(len(out), "дат")


if __name__ == "__main__":
    main()
