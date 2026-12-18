"""Сводная оценка эталона: папки заданий (TICKER_YEAR/ с layout.json, answer_A.json, answer_B.json).

Для каждой пары (отчёт, год, строка):
  - согласие А и Б по адресу;
  - проверки бухгалтерии по значениям А и по значениям Б;
  - сравнение со снимком FinanceMarker (знак не учитываем — у FM расходы положительные;
    отношение ×1000 считаем «разные единицы», а не ошибкой);
  - пересчёт: тот же год в двух отчётах (свой столбец и сравнительный в следующем году).
Запуск: python3 -I etalon_score.py JOBS_DIR FM_SNAPSHOT.csv OUT_DIR
"""
from __future__ import annotations
import csv, json, os, sys, collections
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from resolve import resolve
from checks import check_report

jobs, fm_csv, out = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(out, exist_ok=True)

FM_ALIAS = {"HEAD": ["HEAD", "HHRU"]}
fm = collections.defaultdict(dict)
for r in csv.DictReader(open(fm_csv)):
    if r["standard"] == "МСФО" and r["ptype"] == "year":
        fm[(r["secid"], r["pend"][:4])][r["metric"]] = float(r["value"])

rows, disagree, check_fail, fm_diff, restat = [], [], [], [], []
vals_by = {}  # (ticker, doc_year, year) -> values (по согласованным адресам)
for job in sorted(os.listdir(jobs)):
    d = os.path.join(jobs, job)
    pa, pb = os.path.join(d, "answer_A.json"), os.path.join(d, "answer_B.json")
    if not (os.path.exists(pa) and os.path.exists(pb)):
        print("нет ответа:", job); continue
    tic, dy = job.split("_")
    lay = json.load(open(os.path.join(d, "layout.json")))
    A, B = json.load(open(pa)), json.load(open(pb))
    va, proba = resolve(lay, A)
    vb, probb = resolve(lay, B)
    for p in proba + probb:
        if "посчитано кодом" not in p[3]:
            check_fail.append((job, "адрес", p))
    la, lb = A.get("lines", {}), B.get("lines", {})
    for code in sorted(set(la) | set(lb)):
        # считаем только год отчёта и прошлый: третий столбец (трёхлетние отчёты) дал не каждый чтец
        for y in sorted((set(la.get(code, {})) | set(lb.get(code, {}))) & {dy, str(int(dy) - 1)}):
            x, z = la.get(code, {}).get(y), lb.get(code, {}).get(y)
            norm = lambda a: (a[0] if len(a) == 1 else tuple(sorted(a))) if isinstance(a, list) else a
            x, z = norm(x), norm(z)
            agree = x == z and x is not None
            ca, cb = va.get(y, {}).get(code), vb.get(y, {}).get(code)
            val_agree = ca is not None and cb is not None and abs(abs(ca) - abs(cb)) <= max(0.5, abs(ca) * 1e-6)
            rows.append((job, y, code, x, z, agree, val_agree))
            if not agree:
                cells = {c["addr"]: c for c in lay}
                def show(a):
                    if a is None:
                        return None
                    if isinstance(a, tuple):
                        return (list(a), " + ".join((cells.get(i) or {}).get("label", "?")[:30] for i in a), [(cells.get(i) or {}).get("raw") for i in a])
                    return (a, (cells.get(a) or {}).get("label", "?")[:60], (cells.get(a) or {}).get("raw"))
                disagree.append((job, y, code, show(x), show(z)))
    for name, vv in (("A", va), ("B", vb)):
        for y, v in vv.items():
            for c, r, t in check_report(v):
                if r is not None and t != "ok":
                    check_fail.append((job, name, y, c, round(r, 4), t))
    # согласованные значения
    for y in va:
        agreed = {k: va[y][k] for k in va[y] if k in vb.get(y, {}) and abs(va[y][k] - vb[y][k]) < 1e-6}
        vals_by[(tic, dy, y)] = agreed
        f = {}
        for al in FM_ALIAS.get(tic, [tic]):
            f = f or fm.get((al, y), {})
        if y == dy:  # FM хранит одно значение на период — сравниваем со «своим» отчётом
            for k, v in agreed.items():
                if k not in f or k == "fx_effect_on_cash":
                    continue
                g = f[k]
                if abs(abs(g) - abs(v)) <= max(1.0, abs(v) * 0.005):
                    status = "ok"
                elif v and abs(abs(g) / abs(v) - 1000) < 5 or v and abs(abs(g) / abs(v) - 0.001) < 0.00001:
                    status = "единицы"
                else:
                    status = "разница"
                fm_diff.append((tic, y, k, v, g, status))

for (tic, dy, y), v in vals_by.items():
    if y != dy:
        own = vals_by.get((tic, y, y))
        if own:
            for k in v:
                if k in own and abs(v[k] - own[k]) > max(1.0, abs(own[k]) * 0.001):
                    restat.append((tic, y, k, own[k], v[k], f"в отчёте за {y}: {own[k]:,.0f}; в отчёте за {dy}: {v[k]:,.0f}"))

n = len(rows); ag = sum(r[5] for r in rows); vag = sum(r[6] for r in rows)
one_missing = sum(1 for r in rows if (r[3] is None) != (r[4] is None))
fmc = collections.Counter(s for *_, s in fm_diff)
print(f"отчётов {len({r[0] for r in rows})}, пар (отчёт×год×строка) {n}, А=Б по адресу {ag} ({ag/n*100:.1f}%), "
      f"по значению {vag} ({vag/n*100:.1f}%), один из двух не нашёл {one_missing}")
print(f"проблем проверок/адресов {len(check_fail)}; сверка с FM: {dict(fmc)}; пересчётов прошлых лет {len(restat)}")
by_job = collections.Counter(r[0] for r in rows if not r[5])
print("расхождения А/Б по отчётам:", dict(by_job))
json.dump({"disagree": disagree, "check_fail": check_fail, "fm_diff": [x for x in fm_diff if x[5] != "ok"],
           "restatements": restat}, open(os.path.join(out, "score.json"), "w"), ensure_ascii=False, indent=1, default=str)
with open(os.path.join(out, "rows.csv"), "w") as fh:
    w = csv.writer(fh); w.writerow(["doc", "year", "line", "addr_A", "addr_B", "agree_addr", "agree_value"]); w.writerows(rows)
