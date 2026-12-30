"""Прогон автопроверок по снимку FinanceMarker (МСФО, годовые). Аргумент: путь к CSV выгрузки."""
import csv, sys, collections
sys.path.insert(0, __import__("os").path.dirname(__file__))
from checks import check_report, check_series

data = collections.defaultdict(dict)
for r in csv.DictReader(open(sys.argv[1])):
    if r["standard"] != "МСФО" or r["ptype"] != "year":
        continue
    data[(r["secid"], r["pend"])][r["metric"]] = float(r["value"])

stat = collections.defaultdict(lambda: [0, 0, 0])  # ok, fail, nodata
fails = []
by_co = collections.defaultdict(list)
for (sec, pend), d in data.items():
    by_co[sec].append((pend, d))
    for code, r, txt in check_report(d):
        s = stat[code]
        if r is None: s[2] += 1
        elif txt == "ok": s[0] += 1
        else: s[1] += 1; fails.append((sec, pend, code, r))
for sec, rows in by_co.items():
    rows.sort()
    for p, code, r, txt in check_series(rows):
        s = stat[code if not code.startswith("units") else "units"]
        if txt == "ok": s[0] += 1
        else: s[1] += 1; fails.append((sec, p, code, r))
    stat["units"][0] += 0
print("компаний", len(by_co), "отчётов", len(data))
for k, (ok, f, nd) in stat.items():
    t = ok + f
    print(f"{k:14s} проверено {t:5d}  сошлось {ok/t*100 if t else 0:5.1f}%  не сошлось {f:4d}  нет данных {nd}")
with open(sys.argv[2], "w") as fh:
    w = csv.writer(fh); w.writerow(["secid", "period", "check", "dev"])
    for x in sorted(fails): w.writerow(x)
