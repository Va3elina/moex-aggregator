"""Проверка «в обе стороны»: показатели на 30 июня → избыточная доходность акции за следующие 12 (24) мес.

Протокол — de/hist2008/twoside/protocol.txt. Выход: de/hist2008/twoside/panel.csv, result.json.
  python3 calc/de_twoside.py [--tickers VNA,LEG,...]
"""
import argparse, csv, json, os, random, sqlite3, statistics, sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from de_hist_test import snapshot, add_months  # данные на дату T — тот же код, что в проверке долга

DE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "de")
OUT = os.path.join(DE, "hist2008", "twoside")
PILOT = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "DKG"]
SIGS = {"S1_ltv": -1, "S2_cov": 1, "S3_years": -1, "S4_pnta": -1, "S5_reval": 1, "S6_dltv": -1, "S7_mom": 0}


def prices(tk):
    p = os.path.join(DE, "macro", "px", f"{tk}.csv")
    if not os.path.exists(p):
        return []
    return [(r["date"][:10], float(r["close"]), float(r["adjclose"])) for r in csv.DictReader(open(p))
            if r["close"] not in ("", "nan") and r["adjclose"] not in ("", "nan") and float(r["adjclose"]) > 0]


def at(px, d):
    """Последняя цена не позже d (не старше 10 дней)."""
    best = None
    for row in px:
        if row[0] <= d:
            best = row
        else:
            break
    if best and (date.fromisoformat(d) - date.fromisoformat(best[0])).days <= 10:
        return best
    return None


def latest(con, tk, field, T, flow=False):
    Ts = T.isoformat()
    if flow:
        q = ("select f.end, f.value, f.start from facts f join documents d using(doc_id) where f.company=? and f.field=? "
             "and f.own=1 and d.pub_date<=? and f.instant='' order by f.end desc")
        for en, v, st in con.execute(q, (tk, field, Ts)):
            if st and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380:
                return en, v
        return None
    q = ("select f.instant, f.value from facts f join documents d using(doc_id) where f.company=? and f.field=? "
         "and f.own=1 and d.pub_date<=? and f.instant!='' order by f.instant desc limit 1")
    r = con.execute(q, (tk, field, Ts)).fetchone()
    return r if r and r[0] >= add_months(T, -15).isoformat() else None


def build(con, tickers):
    panel = []
    for tk in tickers:
        px = prices(tk)
        if not px:
            continue
        for y in range(2006, 2026):
            T = date(y, 6, 30)
            p0 = at(px, T.isoformat())
            p1 = at(px, add_months(T, 12).isoformat())
            if not p0 or not p1:
                continue
            s = snapshot(con, tk, T)
            if not s:
                continue
            p2 = at(px, add_months(T, 24).isoformat())
            pm = at(px, add_months(T, -12).isoformat())
            r = {"tk": tk, "T": y, "asof": s["asof"],
                 "S1_ltv": s["S2_co_ltv"] if s["S2_co_ltv"] is not None else s["S1_ltv"],
                 "S2_cov": -s["S3_cov_neg"] if s["S3_cov_neg"] is not None else None,
                 "S3_years": s["S4_years"], "S4_pnta": None, "S5_reval": None, "S6_dltv": None,
                 "S7_mom": p0[2] / pm[2] - 1 if pm else None,
                 "ret12": p1[2] / p0[2] - 1, "ret24": p2[2] / p0[2] - 1 if p2 else None}
            nta = latest(con, tk, "co_nta_per_share", T)
            if nta and nta[1] > 0:
                r["S4_pnta"] = p0[1] / nta[1]
            fv = latest(con, tk, "fair_value_change", T, flow=True)
            if fv:
                ip = con.execute("select value from first_published where company=? and field='investment_property' "
                                 "and instant=?", (tk, str(int(fv[0][:4]) - 1) + fv[0][4:])).fetchone()
                if ip and ip[0] > 0:
                    r["S5_reval"] = fv[1] / ip[0]
            s0 = snapshot(con, tk, add_months(T, -12))
            if s0:
                a = s["S2_co_ltv"] if s["S2_co_ltv"] is not None and s0["S2_co_ltv"] is not None else None
                r["S6_dltv"] = (s["S2_co_ltv"] - s0["S2_co_ltv"]) if a is not None else s["S1_ltv"] - s0["S1_ltv"]
            panel.append(r)
    for k in ("ret12", "ret24"):
        by = {}
        for r in panel:
            if r[k] is not None:
                by.setdefault(r["T"], []).append(r[k])
        for r in panel:
            r["x" + k] = r[k] - statistics.mean(by[r["T"]]) if r[k] is not None and len(by[r["T"]]) >= 4 else None
    return [r for r in panel if r["xret12"] is not None]


def rank(v):
    o = sorted(range(len(v)), key=lambda i: v[i]); rk = [0.0] * len(v); i = 0
    while i < len(o):
        j = i
        while j + 1 < len(o) and v[o[j + 1]] == v[o[i]]:
            j += 1
        for k in range(i, j + 1):
            rk[o[k]] = (i + j) / 2
        i = j + 1
    return rk


def spearman(x, y):
    if len(x) < 4:
        return None
    a, b = rank(x), rank(y)
    ma, mb = statistics.mean(a), statistics.mean(b)
    num = sum((p - ma) * (q - mb) for p, q in zip(a, b))
    den = (sum((p - ma) ** 2 for p in a) * sum((q - mb) ** 2 for q in b)) ** 0.5
    return num / den if den else None


def ic(rows, s, y="xret12"):
    by = {}
    for r in rows:
        if r[s] is not None and r[y] is not None:
            by.setdefault(r["T"], []).append((r[s], r[y]))
    out = {T: spearman([a for a, _ in v], [b for _, b in v]) for T, v in by.items() if len(v) >= 5}
    return {T: v for T, v in out.items() if v is not None}, by


def test(rows, s, y="xret12", n=10000):
    ics, by = ic(rows, s, y)
    if len(ics) < 3:
        return None
    m = statistics.mean(ics.values())
    rnd = random.Random(1); ge = 0
    for _ in range(n):
        vals = []
        for T in ics:
            xs = [a for a, _ in by[T]]; ys = [b for _, b in by[T]]; rnd.shuffle(ys)
            vals.append(spearman(xs, ys))
        ge += abs(statistics.mean(vals)) >= abs(m) - 1e-12
    sd = statistics.stdev(ics.values()) if len(ics) > 1 else 0
    # треть с самым высоким сигналом против трети с самым низким
    hi = lo = []
    hi, lo = [], []
    for T, v in by.items():
        if len(v) < 5:
            continue
        v = sorted(v); k = max(1, round(len(v) / 3))
        lo += [b for _, b in v[:k]]; hi += [b for _, b in v[-k:]]
    return {"years": len(ics), "obs": sum(len(by[T]) for T in ics), "ic": round(m, 3),
            "t": round(m / (sd / len(ics) ** 0.5), 2) if sd else None, "p": round((ge + 1) / (n + 1), 4),
            "pos_years": sum(v > 0 for v in ics.values()),
            "hi_minus_lo_pct": round(100 * (statistics.mean(hi) - statistics.mean(lo)), 1) if hi and lo else None,
            "h1": round(statistics.mean([v for T, v in ics.items() if T <= 2015]), 3) if any(T <= 2015 for T in ics) else None,
            "h2": round(statistics.mean([v for T, v in ics.items() if T >= 2016]), 3) if any(T >= 2016 for T in ics) else None,
            "by_year": {T: round(v, 2) for T, v in sorted(ics.items())}}


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--tickers"); a = ap.parse_args()
    tk = a.tickers.split(",") if a.tickers else PILOT
    con = sqlite3.connect(os.path.join(DE, "fundamentals.db"))
    rows = build(con, tk)
    os.makedirs(OUT, exist_ok=True)
    cols = ["tk", "T", "asof", *SIGS, "ret12", "ret24", "xret12", "xret24"]
    with open(os.path.join(OUT, "panel.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, cols); w.writeheader()
        for r in rows:
            w.writerow({k: (round(r[k], 4) if isinstance(r[k], float) else r[k]) for k in cols})
    res = {"n": len(rows), "companies": len({r["tk"] for r in rows}),
           "years": f"{min(r['T'] for r in rows)}–{max(r['T'] for r in rows)}", "signals": {}}
    print(f"наблюдений {res['n']}, компаний {res['companies']}, T {res['years']}")
    for s, sign in SIGS.items():
        d = test(rows, s)
        d24 = test(rows, s, "xret24", n=2000)
        res["signals"][s] = {"expected_sign": sign, "m12": d, "m24": d24}
        if d:
            print(f"  {s:9} ожид.{sign:+d} | 12м IC {d['ic']:+.3f} t {d['t']} p {d['p']} лет {d['years']} (+ в {d['pos_years']}) "
                  f"верх−низ {d['hi_minus_lo_pct']:+} %/год | половины {d['h1']} / {d['h2']} | 24м IC {d24['ic'] if d24 else None}")
    json.dump(res, open(os.path.join(OUT, "result.json"), "w"), ensure_ascii=False, indent=1)


if __name__ == "__main__":
    main()
