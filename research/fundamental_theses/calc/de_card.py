"""Карточка компании: de/<slug>/card.md.

python3 de_card.py --root de --slug vonovia        (одна)    |   --all   (все из de/companies.csv)

Карточка = ручные разделы (пишут человек и ИИ, скрипт их не трогает) + авто-разделы между маркерами
<!-- AUTO:имя --> … <!-- /AUTO:имя -->, которые скрипт пересобирает из реестра, manifest.csv, pubdates.csv,
базы fundamentals.db и metrics.csv. Карточки и выводы — локально (de/.gitignore), в git только этот код.
"""
import argparse
import csv
import os
import re
import sqlite3

ORDER = {"Q1": 1, "H1": 2, "9M": 3, "FY": 4}

TEMPLATE = """# {name}

<!-- AUTO:profile -->
<!-- /AUTO:profile -->

## Чем живёт компания
_(2–5 строк простыми словами: откуда деньги, на что тратит, сколько долга; заполняется вручную)_

## Ключевые метрики отрасли
_(какие показатели важны именно для этого бизнеса и почему)_

<!-- AUTO:data -->
<!-- /AUTO:data -->

<!-- AUTO:metrics -->
<!-- /AUTO:metrics -->

## Журнал анализа
| Дата | Что сделано | Кто | Проверка (аудитор) | Файл |
|---|---|---|---|---|

## Правки данных
| Дата | Что исправлено | Почему | Источник ошибки |
|---|---|---|---|

## Выводы и гипотезы
_(что видно, с датой и статусом: черновик / подтверждено аудитором / опровергнуто)_

## Открытые вопросы

<!-- AUTO:documents -->
<!-- /AUTO:documents -->
"""


def key(p):
    m = re.fullmatch(r"(..)(\d{4})(?:-(\d{2}))?", p)  # «H12013-14» → год окончания 2014
    y = int(m.group(2)[:2] + m.group(3)) if m and m.group(3) else int(p[-4:])
    return (y, ORDER.get(p[:2], 9))


def block(text, name, body):
    pat = re.compile(rf"<!-- AUTO:{name} -->.*?<!-- /AUTO:{name} -->", re.S)
    return pat.sub(lambda _: f"<!-- AUTO:{name} -->\n{body.rstrip()}\n<!-- /AUTO:{name} -->", text)


def read_csv(p):
    return list(csv.DictReader(open(p))) if os.path.exists(p) else []


def build(root, co):
    d = os.path.join(root, co["slug"])
    path = os.path.join(d, "card.md")
    text = open(path).read() if os.path.exists(path) else TEMPLATE.format(name=co["name"])

    prof = [f"| Поле | Значение |", "|---|---|"]
    for k, lab in [("ticker", "Тикер"), ("isin", "ISIN"), ("lei", "LEI"), ("country", "Страна"),
                   ("sector", "Отрасль"), ("subsector", "Подотрасль"), ("index", "Индекс"),
                   ("standard", "Стандарт"), ("language", "Язык отчётов"), ("status", "Статус"),
                   ("peers", "С кем сравнивать")]:
        if co.get(k):
            prof.append(f"| {lab} | {co[k]} |")
    if co.get("ir_url"):
        prof.append(f"| Отчёты на сайте | {co['ir_url']} |")
    text = block(text, "profile", "\n".join(prof))

    man = read_csv(os.path.join(d, "manifest.csv"))
    pub = {r["period"]: r for r in read_csv(os.path.join(d, "pubdates.csv"))}
    per = sorted({r["period"] for r in man}, key=key, reverse=True)
    docs = ["## Отчёты", f"Всего периодов: {len(per)}" + (f" ({per[-1]} … {per[0]})" if per else ""), "",
            "| Период | Опубликован | Отчёт | ESEF | Презентация |", "|---|---|---|---|---|"]
    for p in per:
        rs = [r for r in man if r["period"] == p]
        link = lambda kind: " ".join(f"[{kind}]({r['url']})" for r in rs if r["kind"] == kind) or "—"
        docs.append(f"| {p} | {pub.get(p, {}).get('pub', '')} | {link('report')} | {link('esef')} | {link('pres')} |")
    text = block(text, "documents", "\n".join(docs))

    data = ["## Данные в базе"]
    db = os.path.join(root, "fundamentals.db")
    if os.path.exists(db) and co.get("db_id"):
        con = sqlite3.connect(db)
        n_doc, = con.execute("select count(*) from documents where company=?", (co["db_id"],)).fetchone()
        src = con.execute("select source, count(*) from facts where company=? group by source", (co["db_id"],)).fetchall()
        rng = con.execute("select min(period_end), max(period_end) from documents where company=?", (co["db_id"],)).fetchone()
        data.append(f"- документов: {n_doc}, период {rng[0]} … {rng[1]}")
        data.append("- фактов: " + ", ".join(f"{s} {n}" for s, n in src) if src else "- фактов: 0")
        work = os.path.join(d, "work")
        if os.path.isdir(work):
            read = sorted(x for x in os.listdir(work) if os.path.exists(os.path.join(work, x, "answer_A.json")))
            mat = sorted(x for x in os.listdir(work) if os.path.exists(os.path.join(work, x, "answer_M.json")))
            data.append(f"- прочитано чтецом: {len(read)} отчётов; график погашений: {len(mat)}")
            todo = [p for p in per if p not in read]
            if todo:
                data.append(f"- не прочитано: {', '.join(sorted(todo, key=key))}")
    else:
        data.append("- в базе пока нет")
    text = block(text, "data", "\n".join(data))

    met = read_csv(os.path.join(d, "metrics.csv"))
    mm = ["## Метрики (по годовым отчётам, авто)"]
    rows = [r for r in met if r["date"].endswith("12-31")][-8:]
    if rows:
        f = lambda x, k=1, pct=False: "—" if not x else (f"{float(x)*100:.0f} %" if pct else f"{float(x)/k:,.1f}")
        mm += ["| Год | Проценты / аренда | Покрытие процентов | Чистый долг, млрд | Долг / недвижимость | Цена / NTA | Акция +12 мес. |",
               "|---|---|---|---|---|---|---|"]
        for r in rows:
            mm.append(f"| {r['date'][:4]} | {f(r['int_to_rent'], pct=True)} | {f(r['icr_cash'])} | {f(r['net_debt'], 1000)} | "
                      f"{f(r['ltv_calc'], pct=True)} | {f(r.get('px_to_nta'))} | {f(r['ret12'], pct=True)} |")
    else:
        mm.append("- ещё не посчитаны")
    text = block(text, "metrics", "\n".join(mm))
    open(path, "w").write(text)
    return path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    ap.add_argument("--slug")
    ap.add_argument("--all", action="store_true")
    a = ap.parse_args()
    reg = read_csv(os.path.join(a.root, "companies.csv"))
    for co in reg:
        if a.all or co["slug"] == a.slug:
            print(build(a.root, co))


if __name__ == "__main__":
    main()
