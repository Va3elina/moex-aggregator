"""Проверка на всей истории: тяжёлый долг на 30 июня → долговое событие в следующие 24 мес.?

Протокол — de/hist2008/protocol.txt (записан до прогона). Выход: de/hist2008/panel.csv, result.json.
  python3 calc/de_hist_test.py
"""
import csv, json, os, random, sqlite3
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
DE = os.path.join(os.path.dirname(HERE), "de")
OUT = os.path.join(DE, "hist2008")
TICKERS = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "AOX", "TLG", "DKG"]
EV_ALIAS = {"ADJ": ["ADJ", "ADJ_RE"]}
GAPS = {"TEG": [("2017-01-01", "2020-12-31")], "HABA": [("2008-01-01", "2015-12-31")],
        "AOX": [("2008-01-01", "2019-12-31")], "DKG": [("1900-01-01", "2021-02-28")],
        "DMRE": [("2024-07-23", "2099-12-31")], "TLG": [("1900-01-01", "2099-12-31")]}
# После закрытия дыр через Unternehmensregister (14.12.2026): UR хранит ad-hoc только с ~12.2016.
GAPS_UR = {"HABA": [("2008-01-01", "2016-12-31")], "AOX": [("2008-01-01", "2016-12-31")],
           "DKG": [("1900-01-01", "2017-01-31")], "TLG": [("1900-01-01", "2016-12-31")]}
if os.environ.get("HIST_GAPS") == "ur":
    GAPS, OUT = GAPS_UR, os.path.join(OUT, "repeat_ur")
    os.makedirs(OUT, exist_ok=True)
YEARS = range(2008, 2025)
SIGS = ["S1_ltv", "S2_co_ltv", "S3_cov_neg", "S4_years"]


def add_months(d, m):
    y, mo = divmod(d.month - 1 + m, 12)
    return date(d.year + y, mo + 1, min(d.day, 30))


def snapshot(con, tk, T):
    """Значения на дату T по опубликованному до T."""
    Ts = T.isoformat()
    lo = add_months(T, -15).isoformat()
    q = ("select f.field, f.instant, f.start, f.end, f.value, f.source, d.pub_date, d.report_type from facts f "
         "join documents d using(doc_id) where f.company=? and f.own=1 and d.pub_date<=? ")
    bal, flow = {}, {}
    for fld, ins, st, en, v, src, pub, rt in con.execute(q, (tk, Ts)):
        if ins:
            if ins < lo:
                continue
            k = (ins, 0 if src == "esef" else 1)
            if fld not in bal or k[0] > bal[fld][0][0] or (k[0] == bal[fld][0][0] and k[1] < bal[fld][0][1]):
                bal[fld] = (k, v)
        elif st and en and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380:
            k = (en, 0 if src == "esef" else 1)
            if fld not in flow or k[0] > flow[fld][0][0] or (k[0] == flow[fld][0][0] and k[1] < flow[fld][0][1]):
                flow[fld] = (k, v)
    b = lambda f: bal[f][1] if f in bal else None
    if b("long_term_debt") is None or not b("investment_property"):
        return None
    asof = bal["long_term_debt"][0][0]
    # все балансовые величины — на одну дату
    same = lambda f: bal[f][1] if f in bal and bal[f][0][0] == asof else None
    nd = (same("long_term_debt") or 0) + (same("current_debt") or 0) - (same("cash_and_equiv") or 0)
    ip = same("investment_property")
    if not ip:
        return None
    r = {"asof": asof, "S1_ltv": nd / ip, "S2_co_ltv": None, "S3_cov_neg": None, "S4_years": None}
    if "co_ltv" in bal and bal["co_ltv"][0][0] >= lo and 0 < bal["co_ltv"][1] < 120:
        r["S2_co_ltv"] = bal["co_ltv"][1] / 100
    ren = flow.get("rental_income"); it = flow.get("interest_expense")
    if ren and it and ren[0][0] == it[0][0] and it[1] > 0:
        r["S3_cov_neg"] = -ren[1] / it[1]
    if ren and ren[1] > 0:
        r["S4_years"] = nd / ren[1]
    return r


def covered(tk, a, b):
    return not any(not (b < g0 or a > g1) for g0, g1 in GAPS.get(tk, []))


def auc(xs, ys):
    pos = [x for x, y in zip(xs, ys) if y]; neg = [x for x, y in zip(xs, ys) if not y]
    if not pos or not neg:
        return None
    s = sum((p > n) + 0.5 * (p == n) for p in pos for n in neg)
    return s / (len(pos) * len(neg))


def perm_p(rows, sig, n=10000, seed=1):
    rows = [r for r in rows if r[sig] is not None]
    a0 = auc([r[sig] for r in rows], [r["event"] for r in rows])
    if a0 is None:
        return None, None
    by = {}
    for i, r in enumerate(rows):
        by.setdefault(r["T"], []).append(i)
    rnd = random.Random(seed); ys = [r["event"] for r in rows]; xs = [r[sig] for r in rows]; ge = 0
    for _ in range(n):
        y2 = ys[:]
        for idx in by.values():
            v = [ys[i] for i in idx]; rnd.shuffle(v)
            for i, vv in zip(idx, v):
                y2[i] = vv
        ge += auc(xs, y2) >= a0 - 1e-12
    return a0, (ge + 1) / (n + 1)


def tercile(rows, sig):
    top = rest = top_e = rest_e = 0
    by = {}
    for r in rows:
        if r[sig] is not None:
            by.setdefault(r["T"], []).append(r)
    for T, rs in by.items():
        rs = sorted(rs, key=lambda r: r[sig], reverse=True)
        k = max(1, round(len(rs) / 3))
        for i, r in enumerate(rs):
            if i < k:
                top += 1; top_e += r["event"]
            else:
                rest += 1; rest_e += r["event"]
    return {"top": f"{top_e}/{top}", "rest": f"{rest_e}/{rest}",
            "top_rate": round(top_e / top, 3) if top else None, "rest_rate": round(rest_e / rest, 3) if rest else None}


def analyze(rows):
    res = {"n": len(rows), "events": sum(r["event"] for r in rows), "companies": len({r["tk"] for r in rows})}
    for s in SIGS:
        a, p = perm_p(rows, s)
        d = {"n": sum(r[s] is not None for r in rows), "auc": round(a, 3) if a else None, "p": round(p, 4) if p else None,
             "terc": tercile(rows, s)}
        loo = [auc([r[s] for r in rows if r["tk"] != t and r[s] is not None],
                   [r["event"] for r in rows if r["tk"] != t and r[s] is not None]) for t in {r["tk"] for r in rows}]
        loo = [x for x in loo if x is not None]
        d["loo_min"] = round(min(loo), 3) if loo else None
        d["loo_max"] = round(max(loo), 3) if loo else None
        for name, cond in [("h1_2008_16", lambda r: r["T"] <= 2016), ("h2_2017_24", lambda r: r["T"] >= 2017),
                           ("no_2021_22", lambda r: r["T"] not in (2021, 2022))]:
            sub = [r for r in rows if cond(r) and r[s] is not None]
            d[name] = {"auc": (round(auc([r[s] for r in sub], [r["event"] for r in sub]), 3)
                               if auc([r[s] for r in sub], [r["event"] for r in sub]) is not None else None),
                       "events": sum(r["event"] for r in sub), "n": len(sub)}
        res[s] = d
    return res


def main():
    con = sqlite3.connect(os.path.join(DE, "fundamentals.db"))
    ev = {}
    for r in csv.DictReader(open(os.path.join(DE, "events", "adhoc_labeled.tsv")), delimiter="\t"):
        if r["debt_code"]:
            ev.setdefault(r["ticker"], []).append(r["date"])
    panel = []
    for tk in TICKERS:
        dates = sorted(d for t in EV_ALIAS.get(tk, [tk]) for d in ev.get(t, []))
        for y in YEARS:
            T = date(y, 6, 30)
            s = snapshot(con, tk, T)
            if not s:
                continue
            a, b = T.isoformat(), add_months(T, 24).isoformat()
            if not covered(tk, a, b):
                continue
            pa = add_months(T, -24).isoformat()
            s.update(tk=tk, T=y, event=int(any(a < d <= b for d in dates)),
                     prior=int(any(pa < d <= a for d in dates)) if covered(tk, pa, a) else None,
                     first_event=next((d for d in dates if a < d <= b), ""))
            panel.append(s)
    with open(os.path.join(OUT, "panel.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, ["tk", "T", "asof", *SIGS, "event", "prior", "first_event"]); w.writeheader()
        for r in panel:
            w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()})
    main_rows = [r for r in panel if r["prior"] == 0]
    res = {"main_new_trouble": analyze(main_rows), "secondary_all": analyze(panel)}
    json.dump(res, open(os.path.join(OUT, "result.json"), "w"), ensure_ascii=False, indent=1)
    for k, v in res.items():
        print(f"== {k}: наблюдений {v['n']}, событий {v['events']}, компаний {v['companies']}")
        for s in SIGS:
            d = v[s]
            print(f"  {s:11} n={d['n']:3} AUC={d['auc']} p={d['p']} LOO {d['loo_min']}..{d['loo_max']} "
                  f"худшая треть {d['terc']['top']} vs {d['terc']['rest']} | 08-16 {d['h1_2008_16']} | 17-24 {d['h2_2017_24']} | без21-22 {d['no_2021_22']}")


if __name__ == "__main__":
    main()
