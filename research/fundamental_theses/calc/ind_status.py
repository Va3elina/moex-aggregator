"""Итог прогона автопрома: оценка каждого отчёта (тождества, масштаб, главные поля, согласие двух чтецов) → status.csv;
прошедшие → de/auto/fundamentals.db (ответ Sonnet; Haiku — второй чтец для сверки).

  ~/.venvs/fund/bin/python calc/ind_status.py            # оценить и записать status.csv
  ~/.venvs/fund/bin/python calc/ind_status.py load       # + загрузить прошедшие и ESEF в базу
"""
import csv, glob, json, os, re, sqlite3, sys
from datetime import datetime
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import de_db, ind_reader as r  # noqa: E402

AUTO = r.AUTO
TICK = {"vw": "VOW3", "bmw": "BMW", "conti": "CON", "elring": "ZIL2", "leoni": "LEO"}
CORE = ["revenue", "ebit", "earnings", "total_assets", "equity", "cfo", "cash_and_equiv"]
CORE_Q = ["revenue", "ebit", "earnings", "total_assets", "equity"]  # кварталы: потоки бывают не у всех


def mem():
    con = sqlite3.connect(":memory:")
    con.executescript(de_db.SCHEMA)
    return con


def pubdate(slug, period, ticker):
    for x in csv.DictReader(open(os.path.join(AUTO, slug, "manifest.csv"))):
        if x["period"] == period and x["kind"] != "esef" and x.get("pub_page"):
            try:
                return de_db.pub_safe(period, ticker, datetime.strptime(x["pub_page"], "%d.%m.%Y").date().isoformat())
            except ValueError:
                pass
    return de_db.pub_safe(period, ticker, "")


DASH = ("–", "-", "−")


def hdr(cells, a):
    """Подпись столбца числа; при минусе отдельной ячейкой («- 109,614», Elring) подпись досталась тире — берём её."""
    c = cells.get(a) or {}
    pg, ln, ci = a.split(".")
    prev = cells.get(f"{pg}.{ln}.c{int(ci[1:]) - 1}")
    h = str(c.get("header") or "")
    if prev and prev["raw"] in DASH and 0 < c.get("x0", 0) - prev["x1"] <= 2:
        h += " " + str(prev.get("header") or "")   # годы обеих ячеек: подпись сдвигается в любую сторону
    return h


def header_ok(d, period, co, sname="answer_s.json"):
    """Поля, где у Sonnet подпись столбца содержит нужный год (cur — год периода, prev — прошлый). Расхождение
    с Haiku по ним — ошибка Haiku: BMW, Haiku брал столбец номера примечания («29», «31») и сдвигал всё на столбец."""
    cells = {c["addr"]: c for c in json.load(open(os.path.join(d, "layout.json")))}
    a = json.load(open(os.path.join(d, sname)))
    _, _, pe = de_db.period_bounds(period, co)
    y = int(pe[:4])
    out, wrong = set(), []
    for f, cols in a.get("lines", {}).items():
        for col, ad in cols.items():
            if col not in ("cur", "prev"):
                continue
            ads = ad if isinstance(ad, list) else [ad]
            want = str(y if col == "cur" else y - 1)
            hdrs = [hdr(cells, x) for x in ads if (cells.get(x) or {}).get("raw") not in DASH]
            if ads and all(want in h for h in hdrs):
                out.add((f, int(col == "cur")))
            elif any(re.search(r"(19|20)\d\d", h) and want not in h for h in hdrs):
                wrong.append(f"{f}.{col}")   # подпись столбца — другой год (Conti FY2023: взят 2022)
    return out, wrong


def evaluate(d, slug, period, sname="answer_s.json"):
    co = TICK[slug]
    out = {}
    for m in ("s", "h"):
        name = sname if m == "s" else "answer_h.json"
        f = os.path.join(d, name)
        if not os.path.exists(f):
            out[m] = None
            continue
        con = mem()
        n, bad = r.load_answer(con, co, period, "", d, name)
        doc = f"{co}:{period}:pdf"
        vals = {(fld, own): v for fld, own, v in con.execute("select field, own, value from facts where doc_id=?", (doc,))}
        ta = abs(vals.get(("total_assets", 1)) or 0)
        tol = max(2.0, ta * 0.001)
        fails = [c for c in r.checks(con, doc) if abs(c[2]) > tol]
        scale = r.scale_issues(con, doc)
        core = CORE_Q if period[:2] in ("Q1", "9M") else CORE
        miss = [c for c in core if (c, 1) not in vals]
        unsure = json.load(open(f)).get("unsure", [])
        out[m] = dict(vals=vals, bad=bad, fails=fails, scale=scale, miss=miss, unsure=unsure)
    s, h = out["s"], out["h"]
    if s is None:
        return dict(ok=0, why="нет ответа Sonnet")
    s_other = {}
    if sname != "answer_s.json":
        con = mem()
        r.load_answer(con, co, period, "", d, "answer_s.json")
        s_other = {(fld, own): v for fld, own, v in con.execute("select field, own, value from facts")}
    dis = []
    trusted, wrong_year = header_ok(d, period, co, sname)
    if h:
        for k, v in s["vals"].items():
            # Haiku сдвинул столбец: его «прошлый год» = «текущий» у Sonnet (столбец примечания перед годами, BMW/Conti)
            shifted = k[1] == 1 and (k[0], 0) in h["vals"] and abs(h["vals"][(k[0], 0)] - v) <= max(1.0, abs(v) * 0.002)
            # номер примечания вместо числа (BMW «29», «31»): у Haiku целое < 100, у Sonnet в 20+ раз больше
            note = k in h["vals"] and float(h["vals"][k]).is_integer() and 0 < abs(h["vals"][k]) < 100 and abs(v) > 20 * abs(h["vals"][k])
            # два независимых прочтения Sonnet (основное и повтор) совпали — это и есть второй чтец
            twice = k in s_other and abs(s_other[k] - v) <= max(1.0, abs(v) * 0.002)
            shifted = shifted or note or twice
            if k in h["vals"] and not k[0].startswith("co_") and abs(v - h["vals"][k]) > max(1.0, abs(v) * 0.002) \
                    and (k[0], k[1]) not in trusted and not shifted:
                dis.append(f"{k[0]}{'' if k[1] else '.prev'}")
    agree = sum(1 for k, v in s["vals"].items() if h and k in h["vals"] and abs(v - h["vals"][k]) <= max(1.0, abs(v) * 0.002))
    # расхождение чтецов допустимо, если поле входит в сошедшееся тождество
    shaky = [x for x in dis if x.split(".")[0] in ("revenue", "ebit", "earnings", "total_assets", "equity", "cfo",
                                                   "cash_and_equiv", "long_term_debt", "current_debt", "inventories", "capex")]
    ok = not wrong_year and not s["bad"] and not s["fails"] and not s["scale"] and len(s["miss"]) <= 1 and len(shaky) <= 2
    why = (f"не тот год {wrong_year}; полей {len(s['vals'])}; согласие с Haiku {agree}; расходятся {dis[:8]}; проверки {s['fails']}; "
           f"масштаб {s['scale'][:3]}; нет {s['miss']}; плохих адресов {len(s['bad'])}; unsure {s['unsure']}")
    return dict(ok=int(ok), why=why, answer=sname)


def main(load=False):
    rows = []
    for d in sorted(glob.glob(os.path.join(AUTO, "*", "work", "*"))):
        slug, period = d.split(os.sep)[-3], d.split(os.sep)[-1]
        if not os.path.exists(os.path.join(d, "answer_s.json")):
            rows.append(dict(company=slug, period=period, ok=0, answer="", why="нет ответа"))
            continue
        e = evaluate(d, slug, period)
        if not e["ok"] and os.path.exists(os.path.join(d, "answer_s2.json")):   # повтор Sonnet (широкие страницы + подсказка)
            e2 = evaluate(d, slug, period, "answer_s2.json")
            e = e2 if e2["ok"] else dict(e2, why="повтор: " + e2["why"])
        rows.append(dict(company=slug, period=period, **e))
    with open(os.path.join(AUTO, "status.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, ["company", "period", "ok", "answer", "why"])
        w.writeheader()
        w.writerows(rows)
    by = {}
    for x in rows:
        by.setdefault(x["company"], [0, 0])
        by[x["company"]][0] += x["ok"]
        by[x["company"]][1] += 1
    print({k: f"{a}/{b}" for k, (a, b) in by.items()}, "всего", sum(x["ok"] for x in rows), "/", len(rows))
    if load:
        con = r.connect()
        n = 0
        for x in rows:
            if not x["ok"]:
                continue
            d = os.path.join(AUTO, x["company"], "work", x["period"])
            co = TICK[x["company"]]
            r.load_answer(con, co, x["period"], pubdate(x["company"], x["period"], co), d, x["answer"])
            n += 1
        for slug, co in TICK.items():
            for m in csv.DictReader(open(os.path.join(AUTO, slug, "manifest.csv"))):
                if m["kind"] == "esef":
                    r.load_esef(con, co, m["period"], pubdate(slug, m["period"], co),
                                os.path.join(AUTO, slug, "raw", m["period"], m["file"]))
        print("загружено отчётов", n)


if __name__ == "__main__":
    main("load" in sys.argv)
