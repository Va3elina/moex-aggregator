"""Чтец промышленных отчётов (автопром): раскладка PDF → модель отдаёт адреса → числа в de/auto/fundamentals.db.

Переиспользует раскладку (layout.py), отбор и отрисовку страниц api_reader; словарь и база — свои (ind_dict),
конвейер недвижимости не затрагивается.

  ~/.venvs/fund/bin/python calc/ind_reader.py prep vw FY2023 VOW3
  ~/.venvs/fund/bin/python calc/ind_reader.py one de/auto/vw/work/FY2023 --model claude-haiku-5-5 --out answer_h.json
  ~/.venvs/fund/bin/python calc/ind_reader.py esef vw VOW3              # все ESEF компании → база (эталон)
  ~/.venvs/fund/bin/python calc/ind_reader.py load de/auto/vw/work/FY2023 VOW3 answer_h.json
"""
import csv, json, os, re, sqlite3, subprocess, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
AUTO = os.path.join(ROOT, "de", "auto")
DB = os.path.join(AUTO, "fundamentals.db")
sys.path.insert(0, HERE)
import api_reader  # noqa: E402
import de_db  # noqa: E402  (period_bounds, prev_period, SCHEMA)
from esef import facts_from_zip  # noqa: E402
from ind_dict import CO_FIELDS, CO_INSTANT, CO_MONEY, EXPENSE_FIELDS, FIELDS, FIELDS_CO, INSTANT, LINE_FIELDS  # noqa: E402

KW = {
    "bs": [r"bilanz", r"summe aktiva", r"summe passiva", r"balance sheet", r"financial position", r"total assets",
           r"total equity and liabilities", r"eigenkapital und schulden", r"non-current assets", r"current liabilities",
           r"kurzfristige schulden", r"vorräte", r"inventories", r"finanzschulden", r"financial liabilities"],
    "pl": [r"gewinn- und verlust", r"gewinn-und-verlust", r"umsatzerlöse", r"umsatzkosten", r"ergebnis vor steuern",
           r"income statement", r"cost of sales", r"profit before tax", r"ertragsteuern", r"net (profit|income)",
           r"revenues?\b", r"operatives ergebnis", r"operating (result|profit)"],
    "cf": [r"kapitalflussrechnung", r"cashflow aus", r"cash ?flows? from", r"cash flow statement", r"zahlungsmittel",
           r"investitionstätigkeit", r"finanzierungstätigkeit", r"operating activities", r"investing activities"],
    "kf": [r"kennzahlen", r"key (figures|financials|data)", r"auslieferungen", r"deliveries", r"absatz",
           r"nettoliquidität", r"net liquidity", r"net financial (assets|debt|position)", r"free cash ?flow",
           r"netto-cashflow", r"auftragseingang", r"order intake", r"belegschaft", r"employees", r"ebit[- ]marg"],
}


TITLES = (r"income statement|gewinn- und verlustrechnung|statement of (financial position|cash flows)|balance sheet|"
          r"konzernbilanz|kapitalflussrechnung|cash flow statement")


def pick_pages(text_pages, wide=False):
    """Как api_reader.pick_pages, но окно формы шире назад (best−2): в промежуточных отчётах накопленное ОПУ стоит
    перед квартальным (VW H1 2024: p40 январь–июнь, p42 апрель–июнь — выигрывал квартал)."""
    def nums(i):
        return len(re.findall(r"\d[\d.,]{2,}", text_pages[i - 1])) if 1 <= i <= len(text_pages) else 0
    chosen = []
    for sec, kws in KW.items():
        sc = []
        for i, t in enumerate(text_pages):
            tl = t.lower()
            hits = sum(len(re.findall(k, tl)) for k in kws)
            if not hits or nums(i + 1) < 15:
                continue
            kinds = sum(1 for k in kws if re.search(k, tl))
            sc.append((kinds * 3 + min(hits, 10) + min(nums(i + 1), 200) / 40, i + 1))
        sc.sort(reverse=True)
        if not sc:
            continue
        best = sc[0][1]
        top = [best, best + 1] if sec == "kf" else [best - 2, best - 1, best, best + 1, best + 2] + [p for _, p in sc[1:2]]
        if wide:
            top += [q for _, p in sc[:3] for q in range(p - 2, p + 3)]
        for p in top:
            if p not in chosen and nums(p) >= 15:
                chosen.append(p)
    # Страницы, где форма названа в заголовке (первые строки) — накопленное ОПУ/потоки промежуточного отчёта
    for i, t in enumerate(text_pages):
        head = " ".join(l.strip() for l in t.split("\n")[:8] if l.strip()).lower()
        if re.search(TITLES, head) and nums(i + 1) >= 15 and i + 1 not in chosen:
            chosen.append(i + 1)
    core = sorted(chosen)
    for a, b in zip(core, core[1:]):
        if 1 < b - a <= 3:
            chosen += [x for x in range(a + 1, b) if nums(x) >= 15 and x not in chosen]
    return sorted(chosen)


_ADDRS = {"type": "array", "items": {"type": "string"}}
SCHEMA = {
    "type": "object", "additionalProperties": False,
    "required": ["lines", "company", "audit_flag", "unsure", "self_check", "notes"],
    "properties": {
        "lines": {"type": "array", "items": {
            "type": "object", "additionalProperties": False, "required": ["field", "cur", "prev", "missing_reason"],
            "properties": {"field": {"type": "string", "enum": LINE_FIELDS}, "cur": _ADDRS, "prev": _ADDRS,
                           "missing_reason": {"type": "string"}}}},
        "company": {"type": "array", "items": {
            "type": "object", "additionalProperties": False, "required": ["field", "cur", "label"],
            "properties": {"field": {"type": "string", "enum": CO_FIELDS}, "cur": _ADDRS, "label": {"type": "string"}}}},
        "audit_flag": {"type": "string"},
        "unsure": {"type": "array", "items": {"type": "string"}},
        "self_check": {"type": "string"},
        "notes": {"type": "array", "items": {"type": "string"}},
    },
}

SYSTEM_TAIL = api_reader.SYSTEM_TAIL.split("company: адрес")[0] + """company: адрес числа + label (как называется, единицы).
audit_flag: ТОЛЬКО отказ аудитора от мнения, отрицательное/модифицированное мнение, «going concern» — текст со страницей.
unsure: только ИМЕНА полей, где не уверен в адресе (столбец, строка, единицы).
Минус отдельной ячейкой «–» прямо перед числом код учитывает сам — адрес ставь на число.
В notes — короткие самопроверки по числам из ячеек.
"""


def system_prompt():
    return open(os.path.join(ROOT, "EXTRACT_BRIEF_IND.md")).read() + SYSTEM_TAIL


def to_answer(j):
    ans = {"lines": {}, "company": {}, "not_found": {}, "notes": list(j.get("notes", [])), "ok": True}
    got = {d["field"]: d for d in j["lines"]}
    for f in LINE_FIELDS:
        d = got.get(f, {"cur": [], "prev": [], "missing_reason": "поле не возвращено"})
        cols = {c: (d[c][0] if len(d[c]) == 1 else d[c]) for c in ("cur", "prev") if d.get(c)}
        if cols:
            ans["lines"][f] = cols
        else:
            ans["not_found"][f] = d.get("missing_reason") or "нет"
    for d in j["company"]:
        if d.get("cur"):
            ans["company"][d["field"]] = {"cur": d["cur"][0], "label": d.get("label", "")}
    ans["unsure"], ans["audit_flag"] = j.get("unsure", []), j.get("audit_flag", "")
    ans["notes"].append("самопроверка: " + j.get("self_check", ""))
    return ans


def build_request(wdir, model, effort="medium", wide=False):
    meta = json.load(open(os.path.join(wdir, "meta.json")))
    text = open(os.path.join(wdir, "text.txt"), errors="replace").read().split("\f")
    pages = pick_pages(text, wide=wide)
    user = (f"Компания: {meta['company']}; период: {meta['period']}; документ: {meta['file']}\nСтраницы: {pages}\n\n"
            + api_reader.render(wdir, pages))
    hint = os.path.join(wdir, "hint.txt")   # повтор после провала: что нашла проверка кода в прошлом ответе
    if os.path.exists(hint):
        user += ("\n\n## Повторное чтение. Проверка кода в прошлом ответе нашла:\n" + open(hint).read()
                 + "\nПроверь столбцы по шапке (год периода — cur, прошлый — prev; столбец номера примечания — не число года), "
                   "единицы и знак; не повторяй ошибку.")
    return dict(model=model, max_tokens=32000,
                system=[{"type": "text", "text": system_prompt(), "cache_control": {"type": "ephemeral"}}],
                messages=[{"role": "user", "content": user}],
                output_config={"effort": effort, "format": {"type": "json_schema", "schema": SCHEMA}}), pages


def one(wdir, model, out, effort="medium", wide=False):
    import anthropic
    api_reader._key()
    params, pages = build_request(wdir, model, effort, wide)
    t = time.time()
    with anthropic.Anthropic().messages.stream(**params) as st:
        msg = st.get_final_message()
    ans = to_answer(api_reader.parse(api_reader.text_of(msg)))
    ans["_api"] = {"model": model, "pages": pages, "usage": msg.usage.model_dump(), "sec": round(time.time() - t)}
    json.dump(ans, open(os.path.join(wdir, out), "w"), ensure_ascii=False, indent=1)
    return ans


# ── пакеты (Message Batches, −50 %)
BATCHES = os.path.join(AUTO, "batches")


def batch_submit(dirs, model, tag, out, effort="medium", wide=False):
    import anthropic
    api_reader._key()
    reqs, idx = [], {}
    for i, d in enumerate(dirs):
        params, pages = build_request(d, model, effort, wide)
        idx[f"r{i}"] = {"dir": d, "pages": pages}
        reqs.append({"custom_id": f"r{i}", "params": params})
    b = anthropic.Anthropic().messages.batches.create(requests=reqs)
    os.makedirs(BATCHES, exist_ok=True)
    json.dump({"id": b.id, "model": model, "out": out, "idx": idx}, open(os.path.join(BATCHES, f"{tag}.json"), "w"), indent=1)
    return b.id


def batch_collect(tag):
    import anthropic
    api_reader._key()
    cl = anthropic.Anthropic()
    st = json.load(open(os.path.join(BATCHES, f"{tag}.json")))
    b = cl.messages.batches.retrieve(st["id"])
    if b.processing_status != "ended":
        return b.processing_status, b.request_counts.model_dump()
    res = {"ok": 0, "err": [], "in": 0, "out": 0}
    for x in cl.messages.batches.results(st["id"]):
        meta = st["idx"][x.custom_id]
        if x.result.type != "succeeded":
            res["err"].append((meta["dir"], x.result.type))
            continue
        msg = x.result.message
        try:
            ans = to_answer(api_reader.parse(api_reader.text_of(msg)))
        except Exception as e:
            res["err"].append((meta["dir"], f"json: {e}"))
            continue
        u = msg.usage.model_dump()
        res["in"] += u["input_tokens"] + (u.get("cache_creation_input_tokens") or 0) + (u.get("cache_read_input_tokens") or 0)
        res["out"] += u["output_tokens"]
        ans["_api"] = {"model": st["model"], "pages": meta["pages"], "usage": u, "batch": tag}
        json.dump(ans, open(os.path.join(meta["dir"], st["out"]), "w"), ensure_ascii=False, indent=1)
        res["ok"] += 1
    return "ended", res


# ── подготовка документа
def prep(slug, period, ticker, name=None):
    raw = os.path.join(AUTO, slug, "raw", period)
    pdfs = [f for f in sorted(os.listdir(raw)) if f.startswith(("report__", "quarterly__")) and f.endswith(".pdf")]
    if not pdfs:
        raise SystemExit(f"{slug} {period}: нет PDF")
    f = os.path.join(raw, pdfs[0])
    d = os.path.join(AUTO, slug, "work", period)
    os.makedirs(d, exist_ok=True)
    if not (os.path.exists(os.path.join(d, "layout.json")) and os.path.getsize(os.path.join(d, "layout.json")) > 100):
        with open(os.path.join(d, "layout.json"), "w") as fh:
            subprocess.run([sys.executable, "-I", os.path.join(HERE, "layout.py"), f], stdout=fh, check=True,
                           env={**os.environ, "LAYOUT_NO_OCR": "1"})
    subprocess.run(["pdftotext", "-layout", f, os.path.join(d, "text.txt")], check=True)
    json.dump({"company": name or ticker, "ticker": ticker, "period": period, "file": pdfs[0]},
              open(os.path.join(d, "meta.json"), "w"), ensure_ascii=False)
    return d


# ── база
def connect():
    return de_db.connect(DB)


def _dates(period, col, field, company, inst):
    kind, ps, pe = de_db.period_bounds(period, company)
    if col == "cur":
        return ("", "", pe) if field in inst else (ps, pe, "")
    pp = de_db.prev_period(period, company)
    if field in inst:
        return "", "", de_db.period_bounds("FY" + pp[2:], company)[2]
    _, pps, ppe = de_db.period_bounds(pp, company)
    return pps, ppe, ""


def load_answer(con, company, period, pub, wdir, ans_name, source="pdf"):
    cells = {c["addr"]: c for c in json.load(open(os.path.join(wdir, "layout.json")))}
    ans = json.load(open(os.path.join(wdir, ans_name)))
    kind, ps, pe = de_db.period_bounds(period, company)
    doc_id = f"{company}:{period}:{source}"
    con.execute("insert or replace into documents values(?,?,?,?,?,?,?,?,?)",
                (doc_id, company, period, kind, ps, pe, pub, json.load(open(os.path.join(wdir, "meta.json")))["file"], source))
    n, bad = 0, []

    DASH = ("–", "-", "−")

    def val(addrs):
        addrs = addrs if isinstance(addrs, list) else [addrs]
        tot, seen = 0.0, set()
        for a in addrs:
            c = cells[a]
            pg, ln, ci = a.split(".")
            nxt = cells.get(f"{pg}.{ln}.c{int(ci[1:]) + 1}")
            if c["raw"] in DASH and nxt and 0 < nxt["x0"] - c["x1"] <= 2:
                c, ci = nxt, f"c{int(ci[1:]) + 1}"   # модель указала на «-» перед числом (Elring «- 91,248»)
            if (pg, ln, ci) in seen:   # список «тире + число» (Elring: [c5 '-', c6 '979,201']) — одно число, не два
                continue
            seen.add((pg, ln, ci))
            v = c["value"]
            prev = cells.get(f"{pg}.{ln}.c{int(ci[1:]) - 1}")
            if prev and prev["raw"] in DASH and 0 < c["x0"] - prev["x1"] <= 2 and v > 0:
                v = -v
            tot += v * (c.get("scale") or 1e6) / 1e6   # список — со знаком (курс + состав группы у BMW)
        return tot

    for field, cols in ans.get("lines", {}).items():
        for col, addrs in cols.items():
            if col not in ("cur", "prev") or not addrs:
                continue
            try:
                v = val(addrs)
            except KeyError as e:
                bad.append(f"{field}.{col}: нет адреса {e}")
                continue
            if field in EXPENSE_FIELDS:
                v = abs(v)
            elif field == "income_tax":
                v = abs(v)  # знак уточняется ниже по тождеству «до налога − после налога»
            st, en, ins = _dates(period, col, field, company, INSTANT)
            con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                        (company, field, st, en, ins, v, "EUR", doc_id, source,
                         addrs if isinstance(addrs, str) else "+".join(addrs), int(col == "cur")))
            n += 1
    # Налог: знак печати ненадёжен («Income tax expense –4,411», «(4,411)», «4,411») → по тождеству EBT − прибыль.
    for own in (1, 0):
        g = dict(con.execute("select field, value from facts where doc_id=? and own=? and field in "
                             "('earnings_wo_tax','earnings','income_tax')", (doc_id, own)).fetchall())
        if len(g) == 3 and (g["earnings_wo_tax"] - g["earnings"]) < 0:
            con.execute("update facts set value=? where doc_id=? and own=? and field='income_tax'", (-g["income_tax"], doc_id, own))
    for field, d in ans.get("company", {}).items():
        a = d["cur"] if isinstance(d["cur"], str) else d["cur"][0]
        if a not in cells:
            bad.append(f"co_{field}: нет адреса {a}")
            continue
        ins = field in CO_INSTANT
        v = val(d["cur"]) if field in CO_MONEY else cells[a]["value"]   # деньги — в млн по масштабу ячейки
        if field == "ind_net_cash" and re.search(r"debt|verschuld|indebted|finanzschulden|net financial liabilit", d.get("label", ""), re.I) \
                and not re.search(r"liquidit|net financial assets|net cash", d.get("label", ""), re.I):
            v = -v   # единый знак: плюс — чистые деньги, минус — чистый долг (Conti «Net indebtedness 4 499» → −4 499)
        con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                    (company, "co_" + field, "" if ins else ps, "" if ins else pe, pe if ins else "",
                     v, d.get("label", ""), doc_id, source, a, 1))
        n += 1
    con.commit()
    return n, bad


def load_esef(con, company, period, pub, zpath):
    kind, ps, pe = de_db.period_bounds(period, company)
    doc_id = f"{company}:{period}:esef"
    con.execute("insert or replace into documents values(?,?,?,?,?,?,?,?,?)",
                (doc_id, company, period, kind, ps, pe, pub, os.path.basename(zpath), "esef"))
    facts = [f for f in facts_from_zip(zpath) if f["dims"] == "" and f["unit"] and f["unit"].upper().endswith("EUR")]
    co = FIELDS_CO.get(company, {})
    n = 0
    for field, (mode, concepts) in {**FIELDS, **co}.items():
        local = field in co
        inst = field in INSTANT
        groups = {}
        for c in concepts:
            for f in facts:
                name = f["concept"].split(":")[-1].lower() if local else f["concept"]
                if name != (c.lower() if local else c):
                    continue
                if (inst and not f["instant"]) or (not inst and not f["start"]):
                    continue
                groups.setdefault((f["start"], f["end"], f["instant"]), {}).setdefault(c, f)
        for (st, en, ins), byc in groups.items():
            if mode == "SUM":
                val = sum(float(x["value"]) for x in byc.values())
            else:
                val = float(byc[next(c for c in concepts if c in byc)]["value"])
            if field in EXPENSE_FIELDS:
                val = abs(val)
            own = int((ins or en) == pe and (inst or st == ps))
            con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                        (company, field, st, en, ins, val / 1e6, "EUR", doc_id, "esef", "+".join(byc), own))
            n += 1
    con.commit()
    return n


def checks(con, doc_id):
    out = []
    for own in (1, 0):
        g = dict(con.execute("select field, value from facts where doc_id=? and own=?", (doc_id, own)).fetchall())
        ta, eq, tl = g.get("total_assets"), g.get("equity"), g.get("total_liabilities")
        if ta is not None and eq is not None and tl is not None:
            out.append(("баланс", own, round(ta - eq - tl, 1)))
        if all(g.get(k) is not None for k in ("cfo", "cfi", "cff", "net_change_in_cash")):
            # «изменение денег» печатают и до курсовой разницы (Conti, Elring, Leoni), и после (VW, BMW) → меньшая невязка
            s3 = g["cfo"] + g["cfi"] + g["cff"]
            d = min((s3 - g["net_change_in_cash"], s3 + (g.get("fx_effect") or 0) - g["net_change_in_cash"]), key=abs)
            out.append(("потоки", own, round(d, 1)))
        if all(g.get(k) is not None for k in ("revenue", "cost_of_sales", "gross_profit")):
            out.append(("валовая", own, round(g["revenue"] - g["cost_of_sales"] - g["gross_profit"], 1)))
    return out


def scale_issues(con, doc_id):
    """Порядок величин: строка больше 1,5 × max(активы, выручка) — почти наверняка тысячи вместо миллионов."""
    out = []
    for own in (1, 0):
        g = dict(con.execute("select field, value from facts where doc_id=? and own=? and field not like 'co_%'", (doc_id, own)).fetchall())
        ta = abs(g.get("total_assets") or 0)
        if ta:  # выручка промышленной компании редко больше 3 × активов; остальное — меньше активов
            out += [(f, own, round(v)) for f, v in g.items() if abs(v) > (5 if f in ("revenue", "cost_of_sales") else 1.5) * ta]
    return out


if __name__ == "__main__":
    a = sys.argv[1:]
    opt = lambda k, d=None: a[a.index(k) + 1] if k in a else d
    if a[0] == "prep":
        print(prep(a[1], a[2], a[3]))
    elif a[0] == "one":
        r = one(a[1], opt("--model", "claude-haiku-5-5"), opt("--out", "answer_api.json"), opt("--effort", "medium"), "--wide" in a)
        print(json.dumps(r["_api"]))
    elif a[0] == "batch-submit":
        dirs = [l.strip() for l in open(a[1]) if l.strip()]
        print(batch_submit(dirs, opt("--model"), opt("--tag"), opt("--out"), opt("--effort", "medium"), "--wide" in a))
    elif a[0] == "batch-collect":
        print(batch_collect(a[1]))
    elif a[0] == "esef":
        con = connect()
        man = list(csv.DictReader(open(os.path.join(AUTO, a[1], "manifest.csv"))))
        for r in man:
            if r["kind"] == "esef":
                print(r["period"], load_esef(con, a[2], r["period"], r["pub_page"], os.path.join(AUTO, a[1], "raw", r["period"], r["file"])))
    elif a[0] == "load":
        con = connect()
        meta = json.load(open(os.path.join(a[1], "meta.json")))
        print(load_answer(con, a[2], meta["period"], "", a[1], a[3], source=opt("--source", "pdf")))
