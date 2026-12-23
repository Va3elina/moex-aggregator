"""Тест долга v2: тяжёлый долг на 30 июня → тяжёлое долговое событие в следующие 24 мес.?

Протокол — de/hist2008/v2/protocol.txt (записан до прогона). Отличия от v1 (calc/de_hist_test.py) — там же.
  python3 calc/de_hist_test_v2.py            # выборка A
  HIST_SAMPLE=B python3 calc/de_hist_test_v2.py   # выборка B (тикеры из de/hist2008/v2/sample_b.tsv, in_test=1)
  HIST_SAMPLE=C / ABC                         # выборка C (de/hist2008/v3, протокол v3/protocol.txt), выход v3/<C|ABC>/
Выход: de/hist2008/v2/<A|B>/panel.csv, result.json.
"""
import csv, json, os, random, sqlite3, statistics
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
DE = os.path.join(os.path.dirname(HERE), "de")
V2 = os.path.join(DE, "hist2008", "v2")
SAMPLE = os.environ.get("HIST_SAMPLE", "A")
V3 = os.path.join(DE, "hist2008", "v3")
OUT = os.path.join(V3 if "C" in SAMPLE else V2, SAMPLE + os.environ.get("HIST_TAG", ""))
os.makedirs(OUT, exist_ok=True)

TICKERS_A = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "AOX", "TLG", "DKG"]
EV_ALIAS = {"ADJ": ["ADJ", "ADJ_RE"]}
# дыры ленты ad-hoc: v1 после Unternehmensregister + найденные аудитом 14.12.2026
GAPS = {"HABA": [("2008-01-01", "2016-12-31")], "AOX": [("2008-01-01", "2016-12-31")],
        "DKG": [("1900-01-01", "2017-01-31")], "TLG": [("1900-01-01", "2016-12-31")],
        "DMRE": [("2024-07-23", "2099-12-31")],
        "GYC": [("1900-01-01", "2016-10-31")], "VNA": [("1900-01-01", "2013-07-10")]}
HEAVY = {"DEFAULT", "RESTRUCT", "COVENANT", "RESCUE_EQUITY", "DELIST_DISTRESS", "STATE_RESCUE"}
YEARS = range(2008, 2025)
SIGS = ["S1_ltv", "S1_ta", "S2_co_ltv", "S3_cov_neg", "S4_years"]
BAL = ["investment_property", "long_term_debt", "current_debt", "cash_and_equiv", "total_assets", "co_ltv"]
FLOW = ["rental_income", "interest_expense"]
HIGH_CHECK = {"investment_property", "long_term_debt", "total_assets", "rental_income", "interest_expense"}


def add_months(d, m):
    y, mo = divmod(d.month - 1 + m, 12)
    return date(d.year + y, mo + 1, min(d.day, 30))


def load_facts(con, tk):
    """Все факты компании own=1 с исправлениями и правилом выбросов. -> список dict."""
    corr = list(csv.DictReader(open(os.path.join(V2, "corrections.tsv")), delimiter="\t"))
    q = ("select f.field, f.instant, f.start, f.end, f.value, f.source, f.doc_id, d.pub_date from facts f "
         "join documents d using(doc_id) where f.company=? and f.own=1 and f.field in (%s)" % ",".join("?" * (len(BAL) + len(FLOW))))
    rows = []
    for fld, ins, st, en, v, src, doc, pub in con.execute(q, (tk, *BAL, *FLOW)):
        if v is None:
            continue
        for c in corr:
            if c["doc_id"] == doc and c["field"] in ("*", fld) and c["date"] in ("*", ins or en):
                v = v * float(c["value"]) if c["action"] == "factor" else (None if c["action"] == "drop" else float(c["value"]))
        if v is None:
            continue
        annual = bool(st and en and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380)
        if not ins and not annual:
            continue
        rows.append(dict(field=fld, instant=ins, end=en, start=st, value=v, src=src, doc=doc, pub=pub, kind="bal" if ins else "flow"))
    # правило выбросов: соседние 4 отчёта того же показателя (по дате)
    out, dropped = [], []
    for fld in set(r["field"] for r in rows):
        if fld == "co_ltv":
            out += [r for r in rows if r["field"] == fld]; continue
        seq = sorted([r for r in rows if r["field"] == fld], key=lambda r: (r["instant"] or r["end"], r["pub"]))
        for i, r in enumerate(seq):
            nb = [abs(x["value"]) for j, x in enumerate(seq) if j != i and abs(j - i) <= 4 and x["value"]]
            if len(nb) >= 2:
                m = statistics.median(nb); q_ = abs(r["value"]) / m if m else 1
                if q_ <= 1 / 30 or (fld in HIGH_CHECK and q_ >= 30):
                    dropped.append((tk, fld, r["doc"], r["instant"] or r["end"], r["value"], round(m, 3))); continue
            out.append(r)
    return out, dropped


def snapshot(facts, T):
    Ts, lo = T.isoformat(), add_months(T, -15).isoformat()
    bal, flow = {}, {}
    for r in facts:
        if r["pub"] > Ts:
            continue
        if r["kind"] == "bal":
            if r["instant"] < lo:
                continue
            k = (r["instant"], 0 if r["src"] == "esef" else 1)
            if r["field"] not in bal or k[0] > bal[r["field"]][0][0] or (k[0] == bal[r["field"]][0][0] and k[1] < bal[r["field"]][0][1]):
                bal[r["field"]] = (k, r["value"])
        else:
            k = (r["end"], 0 if r["src"] == "esef" else 1)
            if r["field"] not in flow or k[0] > flow[r["field"]][0][0] or (k[0] == flow[r["field"]][0][0] and k[1] < flow[r["field"]][0][1]):
                flow[r["field"]] = (k, r["value"])
    if "long_term_debt" not in bal or "investment_property" not in bal:
        return None
    asof = bal["long_term_debt"][0][0]
    same = lambda f: bal[f][1] if f in bal and bal[f][0][0] == asof else None
    ip = same("investment_property")
    if not ip:
        return None
    nd = same("long_term_debt") + (same("current_debt") or 0) - (same("cash_and_equiv") or 0)
    ta = same("total_assets")
    r = {"asof": asof, "S1_ltv": nd / ip, "S1_ta": nd / ta if ta else None, "S2_co_ltv": None, "S3_cov_neg": None,
         "S4_years": None, "ip_share": ip / ta if ta else None}
    if "co_ltv" in bal and 0 < bal["co_ltv"][1] < 120:
        r["S2_co_ltv"] = bal["co_ltv"][1] / 100
    flo = add_months(date.fromisoformat(asof), -12).isoformat()
    ren = flow.get("rental_income"); it = flow.get("interest_expense")
    ren = ren if ren and ren[0][0] >= flo else None
    it = it if it and it[0][0] >= flo else None
    if ren and it and ren[0][0] == it[0][0] and it[1] > 0:
        r["S3_cov_neg"] = -ren[1] / it[1]
    if ren and ren[1] > 0:
        r["S4_years"] = nd / ren[1]
    return r


def covered(tk, a, b):
    return not any(not (b < g0 or a > g1) for g0, g1 in GAPS.get(tk, []))


# ---------- метрики ----------
def wauc(rows, sig, ys=None):
    """AUC внутри года: только пары с одним T."""
    ys = ys if ys is not None else [r["y"] for r in rows]
    by = {}
    for r, y in zip(rows, ys):
        by.setdefault(r["T"], []).append((r[sig], y))
    num = den = 0
    for g in by.values():
        pos = [x for x, y in g if y]; neg = [x for x, y in g if not y]
        num += sum((p > n) + 0.5 * (p == n) for p in pos for n in neg); den += len(pos) * len(neg)
    return num / den if den else None


def pooled_auc(rows, sig):
    pos = [r[sig] for r in rows if r["y"]]; neg = [r[sig] for r in rows if not r["y"]]
    if not pos or not neg:
        return None
    return sum((p > n) + 0.5 * (p == n) for p in pos for n in neg) / (len(pos) * len(neg))


def perm_p(rows, sig, n=10000, seed=1):
    a0 = wauc(rows, sig)
    if a0 is None:
        return None, None
    idx_by = {}
    for i, r in enumerate(rows):
        idx_by.setdefault(r["T"], []).append(i)
    rnd = random.Random(seed); ys = [r["y"] for r in rows]; ge = 0
    for _ in range(n):
        y2 = ys[:]
        for idx in idx_by.values():
            v = [ys[i] for i in idx]; rnd.shuffle(v)
            for i, vv in zip(idx, v):
                y2[i] = vv
        a = wauc(rows, sig, y2)
        ge += a is not None and a >= a0 - 1e-12
    return a0, (ge + 1) / (n + 1)


def episode_p(rows, sig, n=10000, seed=3):
    """p по эпизодам (протокол v3, п.5): эпизод = (компания, первая беда); все его T переставляются вместе
    на случайную другую компанию, у которой есть наблюдения во все эти T."""
    a0 = wauc(rows, sig)
    eps = {}
    for i, r in enumerate(rows):
        if r["y"]:
            eps.setdefault((r["tk"], r.get("first_heavy") or r.get("first_any")), []).append(r["T"])
    if a0 is None or not eps:
        return None
    at = {}
    for i, r in enumerate(rows):
        at.setdefault(r["tk"], {})[r["T"]] = i
    rnd = random.Random(seed); ge = 0; comps = list(at)
    for _ in range(n):
        y2 = [0] * len(rows); used = set()
        for (_, _), Ts in eps.items():
            cand = [c for c in comps if c not in used and all(t in at[c] for t in Ts)]
            if not cand:
                continue
            c = rnd.choice(cand); used.add(c)
            for t in Ts:
                y2[at[c][t]] = 1
        a = wauc(rows, sig, y2)
        ge += a is not None and a >= a0 - 1e-12
    return (ge + 1) / (n + 1)


def boot_ci(rows, sig, n=2000, seed=2):
    comp = sorted({r["tk"] for r in rows}); by = {c: [r for r in rows if r["tk"] == c] for c in comp}
    rnd = random.Random(seed); vals = []
    for _ in range(n):
        smp = [r for c in (rnd.choice(comp) for _ in comp) for r in by[c]]
        a = wauc(smp, sig)
        if a is not None:
            vals.append(a)
    vals.sort()
    return (round(vals[int(0.025 * len(vals))], 3), round(vals[int(0.975 * len(vals)) - 1], 3)) if vals else (None, None)


def analyze(rows):
    res = {"n": len(rows), "events": sum(r["y"] for r in rows), "companies": len({r["tk"] for r in rows})}
    for s in SIGS:
        sub = [r for r in rows if r[s] is not None]
        a, p = perm_p(sub, s)
        loo = [wauc([r for r in sub if r["tk"] != t], s) for t in {r["tk"] for r in sub}]
        loo = [x for x in loo if x is not None]
        d = {"n": len(sub), "events": sum(r["y"] for r in sub), "wauc": round(a, 3) if a is not None else None,
             "p": round(p, 4) if p is not None else None, "p_episodes": (round(episode_p(sub, s), 4) if episode_p(sub, s) is not None else None),
             "episodes": len({(r["tk"], r.get("first_heavy") or r.get("first_any")) for r in sub if r["y"]}),
             "ci95": boot_ci(sub, s),
             "loo_min": round(min(loo), 3) if loo else None, "pooled_auc": (round(pooled_auc(sub, s), 3) if pooled_auc(sub, s) is not None else None)}
        for name, cond in [("h1_2008_16", lambda r: r["T"] <= 2016), ("h2_2017_24", lambda r: r["T"] >= 2017),
                           ("no_2021_22", lambda r: r["T"] not in (2021, 2022))]:
            ss = [r for r in sub if cond(r)]; w = wauc(ss, s)
            d[name] = {"wauc": round(w, 3) if w is not None else None, "events": sum(r["y"] for r in ss), "n": len(ss)}
        res[s] = d
    return res


def load_events():
    ov = list(csv.DictReader(open(os.path.join(V2, "label_overrides.tsv")), delimiter="\t"))
    ev = {}
    srcs = {"A": [os.path.join(DE, "events", "adhoc_labeled.tsv")], "B": [os.path.join(V2, "B_events", "adhoc_labeled_final.tsv")]}
    srcs["C"] = [os.path.join(V3, "C_events", "adhoc_labeled_final.tsv")]
    srcs["AB"] = srcs["A"] + srcs["B"]; srcs["ABC"] = srcs["AB"] + srcs["C"]
    for r in (x for src in srcs[SAMPLE] for x in csv.DictReader(open(src), delimiter="\t")):
        code = r["debt_code"]
        for o in ov:
            if o["ticker"] == r["ticker"] and o["date"] == r["date"] and r["title"].startswith(o["title_start"]):
                code = o["debt_code"]
        if code:
            ev.setdefault(r["ticker"], []).append((r["date"], code))
    for x in filter(None, os.environ.get("HIST_DROP_EVENTS", "").split(",")):  # вариант «без спорной метки», напр. PSDL:2024-12-17
        tk, dt = x.split(":")
        ev[tk] = [e for e in ev.get(tk, []) if e[0] != dt]
    return ev


def tickers():
    if SAMPLE == "A":
        return TICKERS_A
    excl = set(os.environ.get("HIST_EXCLUDE", "").split(",")) - {""}
    files = {"B": ["v2/sample_b.tsv"], "AB": ["v2/sample_b.tsv"], "C": ["v3/sample_c.tsv"], "ABC": ["v2/sample_b.tsv", "v3/sample_c.tsv"]}
    rows = [r for f in files[SAMPLE] for r in csv.DictReader(open(os.path.join(DE, "hist2008", f)), delimiter="\t")]
    out = []
    for r in rows:
        if r.get("in_test") == "1" and r["ticker"] not in excl:
            out.append(r["ticker"])
            if r.get("gaps"):
                GAPS[r["ticker"]] = [tuple(g.split("..")) for g in r["gaps"].split(";")]
    return (TICKERS_A + out) if SAMPLE.startswith("A") else out


def main():
    con = sqlite3.connect(os.path.join(DE, os.environ.get("HIST_DB", "fundamentals.db")))
    ev = load_events()
    panel, dropped_all = [], []
    for tk in tickers():
        facts, dropped = load_facts(con, tk); dropped_all += dropped
        evs = sorted(x for t in EV_ALIAS.get(tk, [tk]) for x in ev.get(t, []))
        for y in YEARS:
            T = date(y, 6, 30)
            s = snapshot(facts, T)
            if not s:
                continue
            a, b = T.isoformat(), add_months(T, 24).isoformat()
            if not covered(tk, a, b):
                continue
            pa = add_months(T, -24).isoformat()
            heavy_in = [d for d, c in evs if a < d <= b and c in HEAVY]
            any_in = [d for d, c in evs if a < d <= b]
            s.update(tk=tk, T=y, ev_heavy=int(bool(heavy_in)), ev_any=int(bool(any_in)),
                     prior_heavy=int(any(pa < d <= a and c in HEAVY for d, c in evs)),
                     prior_any=int(any(pa < d <= a for d, c in evs)),
                     prior_known=int(covered(tk, pa, a)), first_heavy=heavy_in[0] if heavy_in else "",
                     first_any=any_in[0] if any_in else "")
            panel.append(s)
    # протокол v3, п.2д: компании C, у которых в первом наблюдении инвестиционная недвижимость < 50 % активов, — вне главного теста
    if "C" in SAMPLE and not os.environ.get("HIST_NO_2D"):
        c_set = {r["ticker"] for r in csv.DictReader(open(os.path.join(V3, "sample_c.tsv")), delimiter="\t")}
        first = {}
        if os.environ.get("HIST_2D", "report") == "obs":  # отступление: по первому наблюдению панели
            for r in sorted(panel, key=lambda r: r["T"]):
                first.setdefault(r["tk"], r["ip_share"])
        else:  # протокол п.2д: по первому прочитанному годовому отчёту (IP и активы есть)
            for tk in c_set:
                row = con.execute("""select f1.value/f2.value from documents d
                    join facts f1 on f1.doc_id=d.doc_id and f1.field='investment_property' and f1.own=1
                    join facts f2 on f2.doc_id=d.doc_id and f2.field='total_assets' and f2.own=1
                    where d.company=? and d.period like 'FY%' and f2.value>0 order by d.period limit 1""", (tk,)).fetchone()
                first[tk] = row[0] if row else None
        out2d = sorted(t for t, v in first.items() if t in c_set and (v is None or v < 0.5))
        print("вне главного теста по 2д:", out2d)
        panel = [r for r in panel if r["tk"] not in out2d]
    # протокол v3, запись 1: в A+B+C ADLER RE после перехода в Adler Group (04.2020) — один эпизод с ADJ, наблюдения T>=2020 не дублируем
    if SAMPLE == "ABC":
        panel = [r for r in panel if not (r["tk"] == "ADL" and r["T"] >= 2020)]
    cols = ["tk", "T", "asof", *SIGS, "ip_share", "ev_heavy", "ev_any", "prior_heavy", "prior_any", "prior_known", "first_heavy", "first_any"]
    with open(os.path.join(OUT, "panel.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, cols); w.writeheader()
        for r in panel:
            w.writerow({k: (round(r[k], 4) if isinstance(r[k], float) else r[k]) for k in cols})
    with open(os.path.join(OUT, "dropped_outliers.tsv"), "w") as f:
        f.write("tk\tfield\tdoc\tdate\tvalue\tmedian\n")
        for d in dropped_all:
            f.write("\t".join(map(str, d)) + "\n")
    mk = lambda rows, key: [dict(r, y=r[key]) for r in rows]
    res = {
        "MAIN_heavy_new": analyze(mk([r for r in panel if not r["prior_heavy"]], "ev_heavy")),
        "heavy_new_drop_unknown_prior": analyze(mk([r for r in panel if not r["prior_heavy"] and r["prior_known"]], "ev_heavy")),
        "heavy_all": analyze(mk(panel, "ev_heavy")),
        "any_new": analyze(mk([r for r in panel if not r["prior_any"]], "ev_any")),
    }
    json.dump(res, open(os.path.join(OUT, "result.json"), "w"), ensure_ascii=False, indent=1)
    print(f"выброшено выбросов: {len(dropped_all)}")
    for k, v in res.items():
        print(f"== {k}: наблюдений {v['n']}, событий {v['events']}, компаний {v['companies']}")
        for s in SIGS:
            d = v[s]
            print(f"  {s:11} n={d['n']:3} ev={d['events']:2} эп={d['episodes']} wAUC={d['wauc']} p={d['p']} pЭп={d['p_episodes']} CI{d['ci95']} LOOmin={d['loo_min']} "
                  f"pooled={d['pooled_auc']} | 08-16 {d['h1_2008_16']['wauc']}({d['h1_2008_16']['events']}) "
                  f"17-24 {d['h2_2017_24']['wauc']}({d['h2_2017_24']['events']}) без21-22 {d['no_2021_22']['wauc']}({d['no_2021_22']['events']})")


if __name__ == "__main__":
    main()
