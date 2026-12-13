"""Маленькая база фундаментала (SQLite): документы и факты с адресом и версией.

Принцип: одна цифра = одна строка facts с указанием, ИЗ КАКОГО документа она взята и за какой период.
Одна и та же цифра периода встречается несколько раз: в собственном отчёте периода (own=1, «как
опубликовали тогда») и столбцом сравнения в отчёте следующего года (own=0, возможно пересчитанная).
Так «как тогда» и «после пересчёта» получаются запросом, а расхождение двух прочтений — проверкой.

python3 de_db.py init  --db fundamentals.db
python3 de_db.py esef  --db fundamentals.db --company VNA --period FY2024 --pub 2025-03-19 --zip X.zip
"""
import argparse
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(__file__))
from de_dict import EXPENSE_FIELDS, FIELDS, FIELDS_CO, INSTANT  # noqa: E402
from esef import facts_from_zip  # noqa: E402

SCHEMA = """
create table if not exists documents(
  doc_id text primary key, company text, period text, report_type text, -- FY/H1/Q1/9M
  period_start text, period_end text, pub_date text, file text, source text);
create table if not exists facts(
  company text, field text, start text, end text, instant text, value real, -- млн в валюте отчёта
  currency text, doc_id text, source text, address text, own integer,
  primary key(company, field, start, end, instant, doc_id));
create view if not exists first_published as        -- «как знали в день публикации»
  select f.* from facts f join documents d using(doc_id)
  where f.own = 1;
create view if not exists latest as                 -- последняя версия цифры (после пересчётов)
  select f.* from facts f join documents d using(doc_id)
  where d.pub_date = (select max(d2.pub_date) from facts f2 join documents d2 using(doc_id)
                      where f2.company=f.company and f2.field=f.field and f2.start=f.start
                        and f2.end=f.end and f2.instant=f.instant);
"""


def connect(db):
    con = sqlite3.connect(db)
    con.executescript(SCHEMA)
    return con


def period_bounds(period):
    """FY2024 → (2024-01-01, 2024-12-31); H12024 → (…-01-01, …-06-30); Q1 → 03-31; 9M → 09-30."""
    kind, y = period[:-4], period[-4:]
    end = {"FY": "12-31", "H1": "06-30", "Q1": "03-31", "9M": "09-30"}[kind]
    return kind, f"{y}-01-01", f"{y}-{end}"


def load_esef(con, company, period, pub, zpath):
    kind, ps, pe = period_bounds(period)
    doc_id = f"{company}:{period}:esef"
    con.execute("insert or replace into documents values(?,?,?,?,?,?,?,?,?)",
                (doc_id, company, period, kind, ps, pe, pub, os.path.basename(zpath), "esef"))
    facts = [f for f in facts_from_zip(zpath)
             if f["dims"] == "" and f["unit"] and f["unit"].upper().split(":")[-1] == "EUR"]  # не €/акцию
    co = FIELDS_CO.get(company, {})
    if co:  # расширенные понятия компании — по локальному имени; копия факта, оригинал остаётся для общих полей
        canon = {c.lower(): c for _, cs in co.values() for c in cs}
        facts += [dict(f, concept=canon[f["concept"].split(":")[-1].lower()]) for f in facts
                  if f["concept"].split(":")[-1].lower() in canon]
    n = 0
    for field, (mode, concepts) in {**FIELDS, **co}.items():
        inst = field in INSTANT
        groups = {}
        for c in concepts:
            for f in facts:
                if f["concept"] != c:
                    continue
                if inst and not f["instant"]:
                    continue
                if not inst and not f["start"]:
                    continue
                key = (f["start"], f["end"], f["instant"])
                groups.setdefault(key, {}).setdefault(c, f)
        for (st, en, ins), byc in groups.items():
            if mode == "SUM":
                val = sum(float(x["value"]) for x in byc.values())
                addr = "+".join(x["id"] or x["concept"] for x in byc.values())
            else:
                c = next(c for c in concepts if c in byc)
                val, addr = float(byc[c]["value"]), byc[c]["id"] or c
            if field in co and field in EXPENSE_FIELDS:
                val = abs(val)
            own = int((ins or en) == pe and (inst or st == ps))
            con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                        (company, field, st, en, ins, val / 1e6, "EUR", doc_id, "esef", addr, own))
            n += 1
    con.commit()
    return n


def _dates(period, col, field):
    """cur/prev → (start, end, instant) по типу отчёта; баланс prev = 31.12 прошлого года."""
    kind, ps, pe = period_bounds(period)
    y = int(period[-4:])
    if field in INSTANT:
        return ("", "", pe) if col == "cur" else ("", "", f"{y - 1}-12-31")
    if col == "cur":
        return ps, pe, ""
    return f"{y - 1}{ps[4:]}", f"{y - 1}{pe[4:]}", ""


def load_answer(con, company, period, pub, wdir, ans_name="answer_A.json", source="pdf"):
    """Ответ чтеца (адреса) → числа из layout.json → facts. Компании-метрики — с префиксом co_."""
    import json
    cells = {c["addr"]: c for c in json.load(open(os.path.join(wdir, "layout.json")))}
    ans = json.load(open(os.path.join(wdir, ans_name)))
    kind, ps, pe = period_bounds(period)
    doc_id = f"{company}:{period}:{source}"
    con.execute("insert or replace into documents values(?,?,?,?,?,?,?,?,?)",
                (doc_id, company, period, kind, ps, pe, pub, json.load(open(os.path.join(wdir, "meta.json")))["file"], source))
    n, bad = 0, []

    def val(addrs):
        addrs = addrs if isinstance(addrs, list) else [addrs]
        tot = 0.0
        for a in addrs:
            c = cells.get(a)
            if c is None:
                raise KeyError(a)
            sc = (c.get("scale") or 1e6) / 1e6          # в млн
            v = c["value"]
            # «– 19,8»: минус отделён пробелом, раскладка дала ячейку «–» и число без знака (Vonovia 2011–2014)
            pg, ln, ci = a.split(".")
            prev = cells.get(f"{pg}.{ln}.c{int(ci[1:]) - 1}")
            if prev and prev["raw"] in ("–", "-", "−") and 0 < c["x0"] - prev["x1"] <= 2 and v > 0:
                v = -v
            tot += (abs(v) if len(addrs) > 1 else v) * sc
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
            if field in EXPENSE_FIELDS and source in ("pdf", "pdf_hgb"):
                v = -v
            st, en, ins = _dates(period, col, field)
            con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                        (company, field, st, en, ins, v, "EUR", doc_id, source,
                         addrs if isinstance(addrs, str) else "+".join(addrs), int(col == "cur")))
            n += 1
    for field, d in ans.get("company", {}).items():
        addrs = d.get("cur")
        if not addrs:
            continue
        try:
            c = cells[addrs if isinstance(addrs, str) else addrs[0]]
        except KeyError as e:
            bad.append(f"co_{field}: нет адреса {e}")
            continue
        v = c["value"]  # как напечатано: %, € на акцию, млн € — единицы в label
        con.execute("insert or replace into facts values(?,?,?,?,?,?,?,?,?,?,?)",
                    (company, "co_" + field, "" if field in ("ltv", "nta_per_share", "fair_value_portfolio", "units", "vacancy") else ps,
                     "" if field in ("ltv", "nta_per_share", "fair_value_portfolio", "units", "vacancy") else pe,
                     pe if field in ("ltv", "nta_per_share", "fair_value_portfolio", "units", "vacancy") else "",
                     v, d.get("label", ""), doc_id, source, str(addrs), 1))
        n += 1
    con.commit()
    return n, bad


def checks(con, company, doc_id):
    """Баланс и деньги по прочитанным числам документа (own=1 и own=0 отдельно)."""
    out = []
    q = lambda f, own: con.execute("select value from facts where doc_id=? and field=? and own=?", (doc_id, f, own)).fetchone()
    for own in (1, 0):
        g = {f: (q(f, own) or [None])[0] for f in ("total_assets", "equity", "total_liabilities", "cfo", "cfi", "cff", "net_change_in_cash")}
        if None not in (g["total_assets"], g["equity"], g["total_liabilities"]):
            d = g["total_assets"] - g["equity"] - g["total_liabilities"]
            out.append(("баланс", own, round(d, 1)))
        if None not in (g["cfo"], g["cfi"], g["cff"], g["net_change_in_cash"]):
            d = g["cfo"] + g["cfi"] + g["cff"] - g["net_change_in_cash"]
            out.append(("потоки", own, round(d, 1)))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["init", "esef"])
    ap.add_argument("--db", required=True)
    ap.add_argument("--company")
    ap.add_argument("--period")
    ap.add_argument("--pub")
    ap.add_argument("--zip")
    a = ap.parse_args()
    con = connect(a.db)
    if a.cmd == "esef":
        print(a.period, load_esef(con, a.company, a.period, a.pub, a.zip), "фактов")
