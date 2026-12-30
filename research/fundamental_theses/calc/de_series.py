"""Склейка: из накопленных с начала года отчётов (Q1, H1, 9M, FY) — ряды по кварталам и за 12 месяцев.

Как со справками СЧА: квартала Q4 в Германии нет — он = год − 9 мес; Q2 = H1 − Q1; Q3 = 9M − H1.
Нет промежуточного отчёта (до IPO 2013 — только годовые) — точка остаётся годовой, пропуск не выдумывается.
LTM (последние 12 мес.) = YTD текущий + FY прошлого − YTD прошлого.
Версия цифр: «как опубликовали» (own=1, отчёт этого периода) — по умолчанию; «последняя» — vintage='latest'.

python3 de_series.py --db de/fundamentals.db --company VNA --out series.csv
"""
import argparse
import csv
import sqlite3
from collections import defaultdict

FLOW_END = {"Q1": "03-31", "H1": "06-30", "9M": "09-30", "FY": "12-31"}


def load(con, company, vintage="first"):
    """{(field, start, end, instant): (value, pub_date, doc)} — одна версия на точку."""
    rows = con.execute("""select f.field, f.start, f.end, f.instant, f.value, d.pub_date, f.doc_id, f.own, f.source
                          from facts f join documents d using(doc_id) where f.company=?""", (company,)).fetchall()
    best = {}
    for fld, st, en, ins, v, pub, doc, own, src in rows:
        k = (fld, st, en, ins)
        # «как опубликовали»: собственный отчёт периода; ESEF и PDF одного отчёта равноправны (сверены),
        # предпочтение ESEF. Нет собственного — первая по дате публикации версия из столбца сравнения.
        if vintage == "first":
            rank = (0 if own else 1, pub, 0 if src == "esef" else 1)
        else:
            rank = (tuple(-ord(c) for c in pub), 0 if src == "esef" else 1)
        if k not in best or rank < best[k][0]:
            best[k] = (rank, v, pub, doc)
    return {k: (v, pub, doc) for k, (_, v, pub, doc) in best.items()}


def ltm_same_basis(con, company):
    """LTM = YTD(отчёт D) + FY прошлого года (последняя версия, известная к дате D) − YTD прошлого года
    из столбца сравнения ТОГО ЖЕ отчёта D. Так все три слагаемых на одной базе (аудит 13.12.2026:
    9M2026 сменил состав строки «уплаченные проценты», а прошлый 9M в склейке был по старой базе)."""
    rows = con.execute("""select f.field, f.start, f.end, f.value, f.own, d.pub_date, d.doc_id, f.source
                          from facts f join documents d using(doc_id)
                          where f.company=? and f.instant='' and substr(f.start,6)='01-01'""", (company,)).fetchall()
    by_doc = defaultdict(dict)
    fy = defaultdict(list)      # (field, year) -> [(pub, value)]
    for fld, st, en, v, own, pub, doc, src in rows:
        if src == "esef":
            continue  # ESEF сверен с PDF; берём PDF, чтобы столбцы одного документа шли вместе
        by_doc[doc][(fld, st, en, own)] = (v, pub)
        if en[5:] == "12-31":
            fy[(fld, int(en[:4]))].append((pub, v))
    out = {}
    for doc, d in by_doc.items():
        for (fld, st, en, own), (v, pub) in d.items():
            if not own:
                continue
            y = int(en[:4])
            if en[5:] == "12-31":
                out[(fld, en)] = v
                continue
            prev = d.get((fld, f"{y - 1}{st[4:]}", f"{y - 1}{en[4:]}", 0))
            known = [x for x in fy.get((fld, y - 1), []) if x[0] <= pub]
            if prev and known:
                out[(fld, en)] = v + max(known)[1] - prev[0]
    return out


def quarterly(facts):
    """Строки: (field, year, q, value_quarter, value_ytd, value_ltm, pub) для потоков; для баланса — на конец квартала."""
    ytd = defaultdict(dict)     # (field, year) -> {"Q1": (v,pub), ...}
    inst = {}
    for (fld, st, en, ins), (v, pub, doc) in facts.items():
        if ins:
            inst[(fld, ins)] = (v, pub)
        elif st[5:] == "01-01":
            for k, e in FLOW_END.items():
                if en[5:] == e and en[:4] == st[:4]:
                    ytd[(fld, int(en[:4]))][k] = (v, pub)
    out = []
    for (fld, y), d in sorted(ytd.items()):
        prev_y = ytd.get((fld, y - 1), {})
        order = ["Q1", "H1", "9M", "FY"]
        for i, k in enumerate(order):
            if k not in d:
                continue
            v, pub = d[k]
            q = None
            if i == 0:
                q = v
            elif order[i - 1] in d:
                q = v - d[order[i - 1]][0]
            ltm = None
            if k == "FY":
                ltm = v
            elif "FY" in prev_y and k in prev_y:
                ltm = v + prev_y["FY"][0] - prev_y[k][0]
            out.append(dict(field=fld, date=f"{y}-{FLOW_END[k]}", kind="flow", period=k, ytd=v, quarter=q, ltm=ltm, pub=pub))
    for (fld, ins), (v, pub) in sorted(inst.items()):
        out.append(dict(field=fld, date=ins, kind="stock", period="", ytd=v, quarter=None, ltm=None, pub=pub))
    return out


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True)
    ap.add_argument("--company", required=True)
    ap.add_argument("--vintage", default="first", choices=["first", "latest"])
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    con = sqlite3.connect(a.db)
    rows = quarterly(load(con, a.company, a.vintage))
    fix = ltm_same_basis(con, a.company)
    for r in rows:
        if r["kind"] == "flow" and (r["field"], r["date"]) in fix:
            r["ltm"] = fix[(r["field"], r["date"])]
    w = csv.DictWriter(open(a.out, "w", newline=""), fieldnames=list(rows[0].keys()))
    w.writeheader()
    w.writerows(rows)
    print(len(rows), "строк")
