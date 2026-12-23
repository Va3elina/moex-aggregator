"""График погашений долга из answer_M.json (адреса) → числа из layout.json, проверки, сводка по годам отчёта.

python3 de_maturity.py --work de/vonovia/work --out de/vonovia/maturity.csv

Выход: одна строка на (отчёт, вид долга, год погашения) + сводка в stdout:
номинал, средняя ставка (взвешенная по номиналу), доля к погашению за 1/2/3 года, средний срок до погашения.
Корзина «ab YYYY» (и позже) — срок условно YYYY+2 для среднего срока (консервативно мало).
"""
import argparse
import csv
import glob
import json
import os


def num(c):
    v = c.get("value")
    if v is None:
        raw = c["raw"].replace(".", "").replace(",", ".").replace("%", "").strip()
        v = float(raw)
    return float(v)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", required=True)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    out = []
    print("отчёт   долг,млрд  ставка  гасить: 1г    2г    3г   ср.срок,лет")
    for f in sorted(glob.glob(os.path.join(a.work, "FY*/answer_M.json"))):
        ans = json.load(open(f))
        per = ans["period"]
        fy = int(per[2:])
        cells = {c["addr"]: c for c in json.load(open(os.path.join(os.path.dirname(f), "layout.json")))}
        tot_n = tot_cw = 0.0
        by_year = {}
        for r in ans["rows"]:
            n = num(cells[r["nominal"]])
            cp = num(cells[r["coupon"]]) if r.get("coupon") else None
            bsum = 0.0
            for b, ad in r.get("buckets", {}).items():
                v = num(cells[ad])
                bsum += v
                y = int(b.split()[-1]) + (2 if b.startswith("ab") else 0)
                by_year[y] = by_year.get(y, 0) + v
                out.append(dict(period=per, label=r["label"], year=y, bucket=b, amount=v, coupon=cp, nominal=n))
            if abs(bsum - n) > 0.25:
                print("  ⚠", per, r["label"], "корзины", round(bsum, 1), "≠ номинал", n)
            tot_n += n
            if cp is not None:
                tot_cw += cp * n
        tn = num(cells[ans["total"]["nominal"]])
        if abs(tn - tot_n) > 0.25:
            print("  ⚠", per, "строки", round(tot_n, 1), "≠ итог", tn)
        share = lambda k: sum(v for y, v in by_year.items() if y <= fy + k) / tot_n
        wam = sum((y - fy - 0.5) * v for y, v in by_year.items()) / tot_n
        print(f"{per}  {tot_n/1000:6.1f}   {tot_cw/tot_n:5.2f}%   {share(1)*100:4.0f}% {share(2)*100:4.0f}% {share(3)*100:4.0f}%   {wam:4.1f}")
    w = csv.DictWriter(open(a.out, "w", newline=""), fieldnames=list(out[0].keys()))
    w.writeheader()
    w.writerows(out)


if __name__ == "__main__":
    main()
