"""Чтец через Claude API: код отбирает страницы форм, модель возвращает только адреса ячеек (как fundamental-reader).

Ключ — ~/.config/frame/anthropic.env (вне репозитория). Запуск:
  ~/.venvs/fund/bin/python calc/api_reader.py one  de/leg/work/H12024 [--model claude-sonnet-5-5] [--out answer_api.json]
  ~/.venvs/fund/bin/python calc/api_reader.py batch-submit LIST.txt --model ... --tag NAME   (список папок)
  ~/.venvs/fund/bin/python calc/api_reader.py batch-collect NAME
Ответ проверяется тем же кодом, что и ответы агентов: de_db.load_answer + de_db.checks.
"""
import json, os, re, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)


def _key():
    for ln in open(os.path.expanduser("~/.config/frame/anthropic.env")):
        if ln.startswith("ANTHROPIC_API_KEY="):
            os.environ["ANTHROPIC_API_KEY"] = ln.split("=", 1)[1].strip()


KW = {
    "bs": [r"bilanz", r"summe aktiva", r"summe passiva", r"balance sheet", r"financial position", r"total assets",
           r"total equity and liabilities", r"eigenkapital und schulden", r"langfristige vermögenswerte", r"non-current assets",
           r"total liabilities", r"total equity", r"summe schulden", r"summe eigenkapital", r"current liabilities",
           r"kurzfristige schulden", r"kurzfristige verbindlichkeiten", r"deferred tax liabilities"],
    "pl": [r"gewinn- und verlust", r"gewinn-und-verlust", r"periodenergebnis", r"ergebnis vor steuern", r"income statement",
           r"profit or loss", r"profit before tax", r"ertragsteuern", r"net profit", r"profit for the (year|period)"],
    "cf": [r"kapitalflussrechnung", r"cashflow aus", r"cash ?flows? from", r"cash flow statement", r"zahlungsmittel",
           r"net cash", r"investitionstätigkeit", r"finanzierungstätigkeit", r"operating activities"],
    "kf": [r"kennzahlen", r"key (figures|financials|indicators)", r"highlights", r"\bltv\b", r"\bffo\b", r"epra n(ta|av|rv)",
           r"leerstand", r"vacancy", r"\bicr\b", r"loan-to-value", r"unencumbered"],
}


def pick_pages(text_pages, per=2, wide=False):
    """Лучшие страницы по каждой форме: ключевые слова × плотность чисел; к лучшей странице формы — соседняя
    следующая (пассив баланса и вторая половина потоков часто на ней)."""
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
        top = [best, best + 1] if sec == "kf" else [best - 1, best, best + 1, best + 2] + [p for _, p in sc[1:per]]
        if wide:  # повтор после неудачи: три лучших кандидата формы, каждый с соседями ±2
            top += [q for _, p in sc[:3] for q in range(p - 2, p + 3)]
        for p in top:
            if p not in chosen and nums(p) >= 15:
                chosen.append(p)
    # формы МСФО идут подряд: заполнить пропуски внутри блока, если он короткий
    core = sorted(p for p in chosen)
    for a, b in zip(core, core[1:]):
        if 1 < b - a <= 3:
            chosen += [x for x in range(a + 1, b) if nums(x) >= 15 and x not in chosen]
    return sorted(chosen)


def render(wdir, pages):
    cells = json.load(open(os.path.join(wdir, "layout.json")))
    text = open(os.path.join(wdir, "text.txt"), errors="replace").read().split("\f")
    out = []
    for p in pages:
        out.append(f"=== СТРАНИЦА p{p}: текст (для шапки и подписей) ===\n{text[p - 1].rstrip()}\n")
        rows = {}
        for c in cells:
            if c["page"] == p:
                rows.setdefault(c["line"], []).append(c)
        lines = []
        for ln in sorted(rows):
            cs = sorted(rows[ln], key=lambda c: c["x0"])
            lab = (cs[0].get("label") or "")[:70]
            hdr = " ".join(f"{c['addr'].split('.')[-1]}={c['raw']}" + (f"[{c['header']}]" if c.get("header") else "") for c in cs)
            lines.append(f"l{ln} | {lab} | {hdr}")
        sc = next((c.get("scale") for c in cells if c["page"] == p and c.get("scale")), None)
        out.append(f"=== СТРАНИЦА p{p}: ячейки (адрес = p{p}.l<строка>.c<n>; масштаб {sc}) ===\n" + "\n".join(lines) + "\n")
    return "\n".join(out)


SYSTEM_TAIL = """
## Ты работаешь без инструментов
Тебе дали только выбранные кодом страницы: для каждой — текст (pdftotext -layout) и список ячеек с адресами.
Ячейки строки: `c<n>=<как напечатано>[шапка столбца]`. Адрес ячейки = p<стр>.l<строка>.c<n>.
Ответ — строго по заданной схеме (формат API, не раздел «Ответ» выше): lines — по записи на КАЖДОЕ поле словаря, в записи списки адресов cur и prev
(одна строка — один адрес; несколько строк на поле — несколько адресов) и missing_reason, если списки пусты.
Нет строки на данных страницах → пустые списки и причина. Не выдумывай адреса: только из списков ячеек.
company: адрес числа + label (как называется в отчёте, единицы). co_* из словаря выше: co_perpetual_notes → perpetual_notes,
co_icr → icr, co_unencumbered → unencumbered, co_rental_pure → rental_pure, co_da_cf → da_cf, co_ltv → ltv, co_ffo1 → ffo.
audit_flag: ТОЛЬКО отказ аудитора от мнения, отрицательное или модифицированное мнение, «going concern»-оговорка —
текст со страницей. Обычный неаудированный промежуточный отчёт — это норма, пусто.
unsure: только ИМЕНА полей (как в словаре, без пояснений), где ты не уверен, что адрес верный: не тот столбец, не та
строка, другие единицы. Не ставь сюда поле лишь потому, что строка называется иначе или ты следовал правилу словаря —
это пиши в notes. Лучше честно отметить сомнение, чем угадать: такой отчёт перепроверит другая модель.
Минус, стоящий отдельной ячейкой «–» прямо перед числом, код учитывает сам — адрес ставь на число.
Добавь в notes короткие самопроверки (актив = пассив, cfo+cfi+cff = изменение денег) по числам из ячеек.
"""


LINE_FIELDS = ["rental_income", "revenue_property_mgmt", "fair_value_change", "da", "interest_income", "interest_expense",
               "earnings_wo_tax", "income_tax", "earnings", "investment_property", "total_assets", "current_assets",
               "equity", "equity_parent", "total_liabilities", "current_liabilities", "cash_and_equiv", "long_term_debt",
               "current_debt", "long_term_lease", "current_lease", "deferred_tax_liab", "goodwill_intangibles",
               "cfo", "cfi", "cff", "net_change_in_cash", "capex_property", "capex_other", "acquisitions",
               "disposals_proceeds", "cash_paid_for_interest", "dividends_paid", "debt_raised", "debt_repaid", "equity_raised"]
CO_FIELDS = ["ffo", "adj_ebitda", "ltv", "nta_per_share", "fair_value_portfolio", "units", "vacancy",
             "perpetual_notes", "icr", "unencumbered", "rental_pure", "da_cf"]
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


def to_answer(j):
    """Строгий ответ модели → формат answer_A.json (lines/company/not_found/notes)."""
    if isinstance(j.get("lines"), dict):  # старый свободный формат (пачки до строгой схемы)
        return j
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
        f = d["field"]
        if d.get("cur"):
            ans["company"][f] = {"cur": d["cur"][0], "label": d.get("label", "")}
    ans["unsure"] = j.get("unsure", [])
    ans["audit_flag"] = j.get("audit_flag", "")
    ans["notes"].append("самопроверка: " + j.get("self_check", ""))
    return ans


def system_prompt():
    brief = open(os.path.join(ROOT, "EXTRACT_BRIEF_DE.md")).read()
    brief = brief.split("## Режим M")[0] + "\n## Отчёты на английском" + brief.split("## Отчёты на английском")[-1] if "## Режим M" in brief else brief
    return brief + SYSTEM_TAIL


def build_request(wdir, model, effort="medium", wide=False):
    meta = json.load(open(os.path.join(wdir, "meta.json")))
    text = open(os.path.join(wdir, "text.txt"), errors="replace").read().split("\f")
    pages = pick_pages(text, wide=wide)
    user = (f"Компания: {meta.get('company', '')}; период: {meta.get('period', os.path.basename(wdir))}; "
            f"документ: {meta.get('file', '')}\nСтраницы: {pages}\n\n" + render(wdir, pages))
    params = dict(
        model=model, max_tokens=32000,
        system=[{"type": "text", "text": system_prompt(), "cache_control": {"type": "ephemeral"}}],
        messages=[{"role": "user", "content": user}],
        output_config={"effort": effort, "format": {"type": "json_schema", "schema": SCHEMA}},
    )
    return params, pages


def parse(txt):
    txt = txt.strip()
    txt = re.sub(r"^```(json)?|```$", "", txt).strip()
    s, e = txt.find("{"), txt.rfind("}")
    return json.loads(txt[s:e + 1])


def text_of(msg):
    return "".join(b.text for b in msg.content if getattr(b, "type", "") == "text")


def one(wdir, model, out="answer_api.json", effort="medium"):
    import anthropic
    _key()
    cl = anthropic.Anthropic()
    params, pages = build_request(wdir, model, effort)
    t = time.time()
    with cl.messages.stream(**params) as st:
        msg = st.get_final_message()
    ans = to_answer(parse(text_of(msg)))
    ans["_api"] = {"model": model, "pages": pages, "usage": msg.usage.model_dump(), "sec": round(time.time() - t)}
    json.dump(ans, open(os.path.join(wdir, out), "w"), ensure_ascii=False, indent=1)
    return ans


def batch_submit(dirs, model, tag, effort="medium", wide=False):
    import anthropic
    _key()
    cl = anthropic.Anthropic()
    reqs, idx = [], {}
    for i, d in enumerate(dirs):
        params, pages = build_request(d, model, effort, wide)
        cid = f"r{i}"
        idx[cid] = {"dir": d, "pages": pages}
        reqs.append({"custom_id": cid, "params": params})
    b = cl.messages.batches.create(requests=reqs)
    st = os.path.join(ROOT, "de", "batches")
    os.makedirs(st, exist_ok=True)
    json.dump({"id": b.id, "model": model, "idx": idx}, open(os.path.join(st, f"{tag}.json"), "w"), indent=1)
    return b.id


def batch_collect(tag, out="answer_api.json"):
    import anthropic
    _key()
    cl = anthropic.Anthropic()
    st = json.load(open(os.path.join(ROOT, "de", "batches", f"{tag}.json")))
    b = cl.messages.batches.retrieve(st["id"])
    if b.processing_status != "ended":
        return b.processing_status, b.request_counts
    res = {"ok": 0, "err": []}
    for r in cl.messages.batches.results(st["id"]):
        meta = st["idx"][r.custom_id]
        if r.result.type != "succeeded":
            res["err"].append((meta["dir"], r.result.type))
            continue
        try:
            ans = to_answer(parse(text_of(r.result.message)))
        except Exception as e:
            res["err"].append((meta["dir"], f"json: {e}"))
            continue
        ans["_api"] = {"model": st["model"], "pages": meta["pages"], "usage": r.result.message.usage.model_dump(), "batch": tag}
        json.dump(ans, open(os.path.join(meta["dir"], out), "w"), ensure_ascii=False, indent=1)
        res["ok"] += 1
    return "ended", res


if __name__ == "__main__":
    a = sys.argv[1:]
    opt = lambda k, d=None: a[a.index(k) + 1] if k in a else d
    if a[0] == "one":
        r = one(a[1], opt("--model", "claude-sonnet-5-5"), opt("--out", "answer_api.json"), opt("--effort", "medium"))
        print(json.dumps(r["_api"]))
    elif a[0] == "batch-submit":
        dirs = [l.strip() for l in open(a[1]) if l.strip()]
        print(batch_submit(dirs, opt("--model", "claude-sonnet-5-5"), opt("--tag"), opt("--effort", "medium"), "--wide" in a))
    elif a[0] == "batch-collect":
        print(batch_collect(a[1], opt("--out", "answer_api.json")))
