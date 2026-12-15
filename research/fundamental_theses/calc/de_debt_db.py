"""База для теста долга (протокол v3, запись 2): fundamentals.db + отчёты, у которых надёжен баланс.
Отчёт, не прошедший общий фильтр, берётся, если баланс сходится, модель не сомневается в полях S1 и нет ошибок масштаба.
Ответ — последнего этапа, который есть (3 → 2 → 1).  python3 calc/de_debt_db.py  → de/fundamentals_debt.db, debt_db_added.tsv
"""
import csv, json, os, re, shutil, sqlite3, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import api_pipeline as A, de_db

KEY = ["investment_property", "long_term_debt", "current_debt", "cash_and_equiv", "total_assets"]
DB = os.path.join(A.DE, "fundamentals_debt.db")


def scale_factor(con, doc):
    """Документ целиком в тысячах, а раскладка не узнала шапку («€000», «Euro (in thousands)»): активы > 300 млрд «млн».
    Тождество баланса от масштаба не зависит, поэтому делим всё (кроме co_*) на 1000, если после этого активы в норме."""
    ta = (con.execute("select value from facts where doc_id=? and field='total_assets' and own=1", (doc,)).fetchone() or [0])[0]
    if abs(ta) > 300000 and 1 <= abs(ta) / 1000 <= 300000:
        return 0.001
    return 1.0


def apply_factor(con, doc, f):
    if f != 1.0:
        con.execute("update facts set value=value*? where doc_id=? and field not like 'co_%'", (f, doc))


def bal_ok(d, company, period, ans):
    con = sqlite3.connect(":memory:")
    src = sqlite3.connect(os.path.join(A.DE, "fundamentals.db"))
    for (sql,) in src.execute("select sql from sqlite_master where type='table'"):
        con.execute(sql)
    try:
        de_db.load_answer(con, company, period, "2000-01-01", d, ans_name=ans)
    except Exception as e:
        return False, f"загрузка: {e}", 1.0
    doc = f"{company}:{period}:pdf"
    fac = scale_factor(con, doc); apply_factor(con, doc, fac)
    got = {f for (f,) in con.execute("select field from facts where doc_id=? and own=1", (doc,))}
    if not {"investment_property", "long_term_debt", "total_assets"} <= got:
        return False, "нет полей S1", fac
    ta = (con.execute("select value from facts where doc_id=? and field='total_assets' and own=1", (doc,)).fetchone() or [0])[0]
    tol = max(1.0, abs(ta) * 0.002)
    chk = de_db.checks(con, company, doc)
    if not any(k == "баланс" and own == 1 and abs(v) <= tol for k, own, v in chk):
        return False, "баланс не сходится", fac
    unsure = " ".join(json.load(open(os.path.join(d, ans))).get("unsure", []))
    shaky = [f for f in KEY if re.search(rf"\b{f}\b", unsure)]
    if shaky:
        return False, f"сомнение {shaky}", fac
    # масштаб — только по полям S1 (аренда в тысячах при балансе в миллионах S1 не портит)
    sc = [x for x in A.scale_issues(con, doc, period) if not x.startswith("аренда")]
    return (not sc), (f"масштаб {sc}" if sc else f"ok x{fac}"), fac


def main():
    shutil.copy(os.path.join(A.DE, "fundamentals.db"), DB)
    con = de_db.connect(DB)
    st = A.read_status(); added = []
    for d, r in st.items():
        if r["ok"] == "1" or os.path.exists(os.path.join(d, "answer_A.json")):
            continue
        ans = next((A.STAGES[s][2] for s in ("3", "2", "1") if os.path.exists(os.path.join(d, A.STAGES[s][2]))), None)
        if not ans:
            continue
        ok, why, fac = bal_ok(d, r["company"], r["period"], ans)
        if not ok:
            continue
        slug = d.split(os.sep + "de" + os.sep)[-1].split(os.sep)[0]
        pub = {x["period"]: x["pub"] for x in csv.DictReader(open(os.path.join(A.DE, slug, "pubdates.csv")))}.get(r["period"]) \
            or de_db.pub_safe(r["period"], r["company"], "")
        de_db.load_answer(con, r["company"], r["period"], pub, d, ans_name=ans)
        apply_factor(con, f"{r['company']}:{r['period']}:pdf", fac); con.commit()
        added.append((r["company"], r["period"], ans, str(fac)))
    with open(os.path.join(A.DE, "hist2008", "v3", "debt_db_added.tsv"), "w") as f:
        f.write("company\tperiod\tanswer\tfactor\n"); f.writelines("\t".join(a) + "\n" for a in added)
    print("добавлено отчётов", len(added))


if __name__ == "__main__":
    main()
