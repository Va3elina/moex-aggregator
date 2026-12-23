"""Конвейер чтения отчётов через API: Haiku по всем → проверка кодом → Sonnet (широкие страницы) по провалам.

  ~/.venvs/fund/bin/python calc/api_pipeline.py submit 1        # этап 1: все раскладки без ответа → Haiku (batch)
  ~/.venvs/fund/bin/python calc/api_pipeline.py collect 1       # забрать, оценить, записать status.csv
  ~/.venvs/fund/bin/python calc/api_pipeline.py submit 2        # провалы этапа 1 → Sonnet, широкий отбор страниц
  ~/.venvs/fund/bin/python calc/api_pipeline.py collect 2
  ~/.venvs/fund/bin/python calc/api_pipeline.py load            # прошедшие → de/fundamentals.db (ответы агентов не трогает)
Оценка: адреса существуют; баланс и деньги сходятся; есть основные поля. Ответ агента (answer_A.json) главнее.
"""
import csv, json, os, re, sqlite3, sys
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, HERE)
import de_db, api_reader

DE = os.path.join(ROOT, "de")
STAGES = {"1": ("claude-haiku-5-5", False, "answer_api_1.json"), "2": ("claude-sonnet-5-5", True, "answer_api_2.json"),
          "3": ("claude-haiku-5-5", True, "answer_api_3.json"),
          "4": ("claude-sonnet-5-5", True, "answer_api_4.json")}  # 4 = Sonnet по списку (тест долга: отчёты без баланса)  # 3 = Haiku на широких страницах с правилами типовых случаев
CORE = ["total_assets", "equity", "earnings", "rental_income", "cfo", "cfi", "cff", "cash_and_equiv"]
STATUS = os.path.join(DE, "batches", "status.csv")


def companies():
    out = {r["slug"]: r for r in csv.DictReader(open(os.path.join(DE, "companies.csv")))}
    b = os.path.join(DE, "companies_b.csv")  # выборка B теста долга: читаем тем же конвейером, в карточки не идёт
    if os.path.exists(b):
        out.update({r["slug"]: r for r in csv.DictReader(open(b))})
    return out


def docs():
    for slug, r in companies().items():
        w = os.path.join(DE, slug, "work")
        if slug == "vonovia" or not os.path.isdir(w):
            continue
        for p in sorted(os.listdir(w)):
            d = os.path.join(w, p)
            if os.path.exists(os.path.join(d, "layout.json")) and os.path.getsize(os.path.join(d, "layout.json")) > 100:
                yield slug, r["db_id"], p, d


def evaluate(d, company, period, ans_name):
    con = sqlite3.connect(":memory:")
    src = sqlite3.connect(os.path.join(DE, "fundamentals.db"))
    for (sql,) in src.execute("select sql from sqlite_master where type='table'"):
        con.execute(sql)
    try:
        n, bad = de_db.load_answer(con, company, period, "2000-01-01", d, ans_name=ans_name)
    except Exception as e:
        return False, f"загрузка: {e}"
    doc = f"{company}:{period}:pdf"
    got = {f for (f,) in con.execute("select field from facts where doc_id=? and own=1", (doc,))}
    miss = [f for f in CORE if f not in got]
    ta = (con.execute("select value from facts where doc_id=? and field='total_assets' and own=1", (doc,)).fetchone() or [0])[0]
    tol = max(1.0, abs(ta) * 0.002)
    fails = [(k, own, round(v, 1)) for k, own, v in de_db.checks(con, company, doc) if abs(v) > tol]
    quarterly_lite = period.startswith(("Q1", "9M", "Q3"))
    unsure = " ".join(json.load(open(os.path.join(d, ans_name))).get("unsure", []))
    shaky = [f for f in CORE + ["interest_expense", "long_term_debt", "current_debt"] if re.search(rf"\b{f}\b", unsure)]
    # Сомнение снимает проверка кода: поле входит в тождество, которое посчитано и сошлось.
    done = {k for k, own, v in de_db.checks(con, company, doc) if own == 1 and abs(v) <= tol}
    covered = (({"total_assets", "equity"} if "баланс" in done else set())
               | ({"cfo", "cfi", "cff"} if "потоки" in done else set()))
    waived = [f for f in shaky if f in covered]
    shaky = [f for f in shaky if f not in covered]
    if shaky:
        return False, f"модель не уверена: {shaky}; нет {miss}; проверки {fails}"
    scale = scale_issues(con, doc, period)
    if scale:
        return False, f"масштаб: {scale}; нет {miss}; проверки {fails}"
    ok = not bad and not fails and (len(miss) <= 1 or (quarterly_lite and len(miss) <= 4))
    return ok, f"фактов {n}; нет {miss}; проверки {fails}; плохих адресов {len(bad)}" + (f"; сомнение снято проверкой {waived}" if waived else "")


def scale_issues(con, doc, period):
    """Порядок величин (млн €): ловит единицы, которые проверки баланса не видят (тождество сходится в любых единицах)."""
    g = dict(con.execute("select field, value from facts where doc_id=? and own=1", (doc,)).fetchall())
    out = []
    ta = g.get("total_assets")
    if ta is not None and not (1 <= abs(ta) <= 300000):
        out.append(f"активы {ta:,.0f} млн")
    months = {"FY": 12, "H1": 6, "Q1": 3, "9M": 9}[period[:2]]
    if ta and g.get("rental_income") and abs(g["rental_income"]) * 12 / months > 0.5 * abs(ta):
        out.append(f"аренда {g['rental_income']:,.1f} при активах {ta:,.1f}")
    for f in ("cash_and_equiv", "equity", "investment_property"):
        if ta and g.get(f) and abs(g[f]) > 1.05 * abs(ta):
            out.append(f"{f} больше активов")
    return out


def read_status():
    if not os.path.exists(STATUS):
        return {}
    return {r["dir"]: r for r in csv.DictReader(open(STATUS))}


def write_status(st):
    with open(STATUS, "w", newline="") as f:
        w = csv.DictWriter(f, ["dir", "company", "period", "stage", "ok", "why"])
        w.writeheader()
        for r in st.values():
            w.writerow(r)


def submit(stage):
    model, wide, out = STAGES[stage]
    st = read_status()
    if stage == "4":  # список папок в файле: rest = путь к списку
        todo = [l.strip() for l in open(sys.argv[3]) if l.strip() and not os.path.exists(os.path.join(l.strip(), out))]
    elif stage == "1":
        todo = [d for s, c, p, d in docs() if not os.path.exists(os.path.join(d, out)) and d not in st]
    else:
        todo = [k for k, r in st.items() if r["ok"] != "1" and not os.path.exists(os.path.join(k, out))]
    if not todo:
        print("нечего отправлять"); return
    tag = f"stage{stage}_{len(os.listdir(os.path.join(DE, 'batches'))) if os.path.isdir(os.path.join(DE, 'batches')) else 0}"
    bid = api_reader.batch_submit(todo, model, tag, "medium", wide)
    print(tag, bid, len(todo))


def collect(stage):
    model, wide, out = STAGES[stage]
    st = read_status()
    bdir = os.path.join(DE, "batches")
    for fn in sorted(os.listdir(bdir)):
        if not fn.startswith(f"stage{stage}_") or not fn.endswith(".json"):
            continue
        tag = fn[:-5]
        meta = json.load(open(os.path.join(bdir, fn)))
        if meta.get("collected"):
            continue
        res = api_reader.batch_collect(tag, out)
        print(tag, res[0], res[1] if res[0] == "ended" else "")
        if res[0] != "ended":
            continue
        meta["collected"] = True
        json.dump(meta, open(os.path.join(bdir, fn), "w"), indent=1)
    ids = {s: r["db_id"] for s, r in companies().items()}
    for s, c, p, d in docs():
        if not os.path.exists(os.path.join(d, out)):
            continue
        if d in st and st[d]["ok"] == "1":
            continue
        ok, why = evaluate(d, c, p, out)
        st[d] = {"dir": d, "company": c, "period": p, "stage": stage, "ok": "1" if ok else "0", "why": why}
    write_status(st)
    n_ok = sum(1 for r in st.values() if r["ok"] == "1")
    print(f"прошли {n_ok} из {len(st)}")


def reeval(everything=False):
    """Пересчитать статус по уже полученным ответам (без запросов к API); everything — и прошедших (после правки раскладки)."""
    st = read_status()
    for d, r in st.items():
        if r["ok"] == "1" and not everything:
            continue
        out = STAGES[r["stage"]][2]
        if not os.path.exists(os.path.join(d, out)):
            continue
        ok, why = evaluate(d, r["company"], r["period"], out)
        r["ok"], r["why"] = ("1" if ok else "0"), why
    write_status(st)
    print(f"прошли {sum(1 for r in st.values() if r['ok'] == '1')} из {len(st)}")


def load():
    st = read_status()
    con = de_db.connect(os.path.join(DE, "fundamentals.db"))
    n = 0
    for d, r in st.items():
        if r["ok"] != "1" and not os.path.exists(os.path.join(d, "answer_A.json")):
            continue
        slug = d.split(os.sep + "de" + os.sep)[-1].split(os.sep)[0] if os.sep + "de" + os.sep in d else d.split("/")[1]
        if os.path.exists(os.path.join(d, "answer_A.json")):
            ans = "answer_A.json"  # эталон агента важнее ответа API
        else:
            ans = STAGES[r["stage"]][2]
        pub = {x["period"]: x["pub"] for x in csv.DictReader(open(os.path.join(DE, slug, "pubdates.csv")))}.get(r["period"])
        if not pub:  # даты нет вовсе — срок по закону (не раньше настоящего выхода)
            pub = de_db.pub_safe(r["period"], r["company"], "")
        de_db.load_answer(con, r["company"], r["period"], pub, d, ans_name=ans)
        n += 1
    print("загружено документов", n)


if __name__ == "__main__":
    cmd, *rest = sys.argv[1:]
    {"submit": lambda: submit(rest[0]), "collect": lambda: collect(rest[0]), "load": load, "reeval": lambda: reeval("all" in rest)}[cmd]()
