"""Карточки автопрома одной страницей: de/auto/cards.html (локально, в git не идёт — de/.gitignore).

Для VW, BMW, Continental, ElringKlinger, Leoni на одной шкале времени:
  цена акции (лог) · выручка за 12 мес. · маржа EBIT за 12 мес. · свободный денежный поток промышленного бизнеса
  за 12 мес. · чистые деньги (+) / чистый долг (−) · запасы в днях себестоимости · продажи машин за 12 мес. (VW, BMW)
  и поверх — ad-hoc события (de/auto/events/adhoc_labeled.tsv, если собраны).

Склейка — как в de_series.py: 12 мес. = накопленное с начала года + прошлый год − то же накопленное прошлого года,
прошлогодние слагаемые берутся из столбца сравнения ТОГО ЖЕ отчёта. Если компания пересчитала прошлый год
(новая база: отделение бизнеса, смена стандарта), прошлогодний годовой итог масштабируется на ту же долю —
так ряд не склеивает «старую» и «новую» компанию вслепую; такие точки помечены на графиках.

Очистка до склейки (каждая замена печатается):
  * продажи машин — в тыс. шт. (отчёты пишут то штуки, то тысячи, то миллионы);
  * своя цифра отчёта, отличающаяся в 2,5+ раза от той же точки в столбце сравнения другого отчёта → берётся та;
  * годовая цифра потока меньше девятимесячной того же года, или ровно равная прошлогодней → выброшена
    (модель взяла не ту строку или не тот столбец);
  * чистые деньги/долг: VW и BMW — без знака (это всегда чистые деньги автобизнеса, банк отдельно);
    остальные — знак как у нашего расчёта (деньги + бумаги − долг).

  python3 calc/ind_cards_html.py            → de/auto/cards.html
"""
import csv, html, math, os, sqlite3, sys
from collections import defaultdict
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from de_cards_html import chart, d2f, CSS  # noqa: E402  оформление общее с недвижимостью

AUTO = os.path.join(os.path.dirname(HERE), "de", "auto")
OUT = os.path.join(AUTO, "cards.html")

COS = [  # тикер, имя, что за компания
    ("VOW3", "Volkswagen", "автоконцерн, свой банк VW Financial Services"),
    ("BMW", "BMW", "автоконцерн, свой банк BMW Financial Services"),
    ("CON", "Continental", "поставщик: шины, ContiTech; Automotive отделён как Aumovio (09.2025)"),
    ("ZIL2", "ElringKlinger", "поставщик: прокладки, экраны, батарейные компоненты"),
    ("LEO", "Leoni", "поставщик: жгуты проводов и кабели; делистинг 2023 после реструктуризации"),
]
HAS_BANK = {"VOW3", "BMW"}
SMALL = {"ZIL2", "LEO"}           # графики денег в млн €
POSITIVE = {"revenue", "cost_of_sales", "inventories", "total_assets", "co_units"}
MONOTONE = {"revenue", "cost_of_sales", "co_units"}     # накопленное с начала года только растёт
FLOW_END = {"Q1": "03-31", "H1": "06-30", "9M": "09-30", "FY": "12-31"}
LOG = []


# ---------- данные ----------
def rows_of(con, co):
    q = """select f.field, f.start, f.end, f.instant, f.value, f.own, d.pub_date, f.doc_id, f.source
           from facts f join documents d using(doc_id) where f.company=?"""
    out = []
    for fld, st, en, ins, v, own, pub, doc, src in con.execute(q, (co,)):
        if src == "esef":
            continue  # ESEF сверен с PDF; берём PDF, чтобы столбцы одного документа шли вместе
        out.append(dict(f=fld, st=st, en=en, ins=ins, v=v, own=own, pub=pub, doc=doc))
    return out


def norm_units(rows, co):
    for r in rows:
        if r["f"] != "co_units":
            continue
        v = r["v"]
        if v > 100_000:
            r["v"] = v / 1000
        elif 0 < v < 100:
            r["v"] = v * 1000
        if r["v"] != v and r["own"]:
            LOG.append(f"{co} продажи {r['en']}: {v:,.0f} → {r['v']:,.0f} тыс. шт.")


def clean(rows, co):
    key = lambda r: (r["f"], r["st"], r["en"], r["ins"])
    by = defaultdict(list)
    for r in rows:
        by[key(r)].append(r)
    drop = set()
    # 0) годовой цифры нет в своём отчёте (не прочитана) → из столбца сравнения следующего годового
    for k, rs in by.items():
        if k[3] or k[2][5:] != "12-31" or any(r["own"] for r in rs):
            continue
        a = sorted(rs, key=lambda r: r["pub"])[0]
        if k[0] in ("revenue", "ebit", "cost_of_sales", "co_ind_fcf", "co_units"):
            a["own"] = 1
            a["late"] = True
            LOG.append(f"{co} {k[0]} {k[2][:4]}: в годовом отчёте не прочитана → {a['v']:,.1f} из {a['doc']}")
    # 1) своя цифра против столбца сравнения других отчётов
    for k, rs in by.items():
        own = [r for r in rs if r["own"]]
        alt = [r for r in rs if not r["own"]]
        if not own or not alt or k[0] not in POSITIVE:
            continue
        o, a = own[0], sorted(alt, key=lambda r: r["pub"])[0]
        if o["v"] > 0 and a["v"] > 0 and not 0.4 < o["v"] / a["v"] < 2.5:
            LOG.append(f"{co} {k[0]} {k[2] or k[3]}: {o['v']:,.3f} → {a['v']:,.1f} (из столбца сравнения {a['doc']})")
            o["v"] = a["v"]
    # 2) годовая меньше девятимесячной / ровно как прошлогодняя
    own = {key(r): r for r in rows if r["own"]}
    for (f, st, en, ins), r in own.items():
        if ins or f not in MONOTONE or en[5:] != "12-31":
            continue
        y = en[:4]
        nine = own.get((f, st, f"{y}-09-30", ""))
        prev = own.get((f, f"{int(y) - 1}-01-01", f"{int(y) - 1}-12-31", ""))
        why = None
        if nine and r["v"] < 0.95 * nine["v"]:
            why = f"годовая {r['v']:,.1f} меньше 9 мес. {nine['v']:,.1f}"
        elif prev and r["v"] == prev["v"] and r["v"]:
            why = f"ровно как год назад ({r['v']:,.1f}) — взят прошлогодний столбец"
        if why:
            LOG.append(f"{co} {f} {y}: выброшена, {why}")
            drop.add(id(r))
    fyv = {(f, en[:4]): r for (f, st, en, ins), r in own.items() if not ins and en[5:] == "12-31" and st[5:] == "01-01"}
    for (f, y), r in fyv.items():  # масштаб: годовая в 5+ раз отличается от обоих соседних лет
        nb = [fyv.get((f, str(int(y) + d))) for d in (-1, 1)]
        nb = [n["v"] for n in nb if n and n["v"] > 0]
        if f in POSITIVE and nb and all(not 0.2 < r["v"] / n < 5 for n in nb if r["v"] > 0) and id(r) not in drop:
            LOG.append(f"{co} {f} {y}: выброшена, {r['v']:,.3f} не в масштабе соседних лет")
            drop.add(id(r))
    for k, r in own.items():  # то же правило для любых периодов: ровно как год назад
        f, st, en, ins = k
        if ins or f not in MONOTONE or en[5:] == "12-31":
            continue
        y = int(en[:4])
        prev = own.get((f, f"{y - 1}{st[4:]}", f"{y - 1}{en[4:]}", ""))
        if prev and r["v"] == prev["v"] and r["v"]:
            LOG.append(f"{co} {f} {en}: выброшена, ровно как год назад ({r['v']:,.1f})")
            drop.add(id(r))
    return [r for r in rows if id(r) not in drop]


def ltm(rows, field, base=None):
    """[(date, value_12m, ratio)] — ratio ≠ None, если прошлый год пересчитан на новую базу (доля новой базы).

    base — {дата: ratio} по выручке: для полей, которые сами по себе не годятся для оценки доли (EBIT может быть
    около нуля или менять знак), пересчёт прошлого года берётся по выручке."""
    rs = [r for r in rows if r["f"] == field and not r["ins"] and r["st"][5:] == "01-01" and r["st"][:4] == r["en"][:4]]
    by_doc = defaultdict(dict)
    fy = defaultdict(list)
    own_ytd = {}
    for r in rs:
        by_doc[r["doc"]][(r["st"], r["en"], r["own"])] = r
        if r["en"][5:] == "12-31":
            fy[int(r["en"][:4])].append((r["pub"], r["v"]))
        if r["own"]:
            own_ytd[r["en"]] = r["v"]
    out = {}
    for doc, d in by_doc.items():
        for (st, en, own), r in d.items():
            if not own:
                continue
            y = int(en[:4])
            if en[5:] == "12-31":
                out[en] = (r["v"], None)
                continue
            old = own_ytd.get(f"{y - 1}{en[4:]}")
            prev = d.get((f"{y - 1}{st[4:]}", f"{y - 1}{en[4:]}", 0))
            pv = prev["v"] if prev else old  # нет столбца сравнения → своя цифра прошлого года (как de_series)
            known = [x for x in fy.get(y - 1, []) if x[0] <= r["pub"]] or sorted(fy.get(y - 1, []))[:1]
            if pv is None or not known:
                continue
            fy_prev = max(known)[1]
            own_ratio = pv / old if old and pv and old * pv > 0 else None
            ratio = None
            if own_ratio and abs(own_ratio - 1) > 0.10 and field in MONOTONE:
                ratio = own_ratio
            elif base and en in base:
                ratio = base[en]
            if ratio:
                # прошлый год пересчитан на новую базу: годовой итог прошлого года — пересчитанный из более
                # позднего отчёта (столбец сравнения), если есть; иначе для растущих полей — масштаб по доле;
                # для EBIT/FCF без пересчитанного итога точку не ставим (вслепую не склеиваем)
                restated = [v for p_, v in fy.get(y - 1, []) if abs(v / fy_prev - 1) > 0.05] if fy_prev else []
                later = [x for x in fy.get(y - 1, []) if x[1] in restated]
                if later:
                    fy_prev = max(later)[1]
                elif field in MONOTONE:
                    fy_prev *= ratio
                else:
                    continue
            out[en] = (r["v"] + fy_prev - pv, ratio)
    return sorted((d, v, rb) for d, (v, rb) in out.items())


def inst(rows, field):
    d = {}
    for r in sorted(rows, key=lambda r: (not r["own"], r["pub"])):
        if r["f"] == field and r["ins"]:
            d.setdefault(r["ins"], r["v"])
    return d


def net_cash(rows, co):
    comp = inst(rows, "co_ind_net_cash")
    cash, sec = inst(rows, "cash_and_equiv"), inst(rows, "current_securities")
    ltd, cd = inst(rows, "long_term_debt"), inst(rows, "current_debt")
    ours = {}
    for d in set(cash) & set(ltd):
        ours[d] = cash[d] + sec.get(d, 0) - ltd[d] - cd.get(d, 0)
    out = []
    for d, v in sorted(comp.items()):
        if co in HAS_BANK:
            nv = abs(v)
        elif d in ours:
            nv = math.copysign(abs(v), ours[d])
        else:
            continue
        if nv != v:
            LOG.append(f"{co} чистые деньги {d}: знак {v:,.1f} → {nv:,.1f}")
        out.append((d, nv))
    return out, sorted(ours.items())


def load_px(tk):
    p = os.path.join(AUTO, "macro", "px", f"{tk}.csv")
    if not os.path.exists(p):
        return []
    rows = [(r["date"], float(r["close"])) for r in csv.DictReader(open(p)) if r["close"] not in ("", "nan")]
    return [x for x in rows if x[0] >= "2014-01-01"][::5]


def load_events():
    p = os.path.join(AUTO, "events", "adhoc_labeled.tsv")
    ev = defaultdict(list)
    if os.path.exists(p):
        for r in csv.DictReader(open(p), delimiter="\t"):
            ev[r["ticker"]].append(r)
    return ev


# ---------- страница ----------
TERMS = """
<details><summary><b>Что на графиках (термины)</b></summary><dl class="terms">
<dt>За 12 месяцев (TTM, trailing twelve months)</dt><dd>Сумма за последние четыре квартала. Немецкие компании публикуют
накопленное с начала года (квартал, полугодие, 9 мес., год); 12 мес. = накопленное + прошлый год − то же накопленное
прошлого года. Сглаживает сезонность и даёт точку каждый квартал.</dd>
<dt>Маржа EBIT</dt><dd>Операционная прибыль (до процентов и налога) делить на выручку. У VW и BMW — по всей группе,
вместе с банком; без банка компании дают отдельно (в базе есть, здесь не показано).</dd>
<dt>FCF промышленного бизнеса (free cash flow)</dt><dd>Деньги от операций минус вложения в заводы и разработки — без
банка. Сколько живых денег бизнес приносит на дивиденды и погашение долга. Как считает сама компания.</dd>
<dt>Чистые деньги / чистый долг</dt><dd>Деньги и ликвидные бумаги минус долги. Плюс — денег больше, чем долга. У VW и BMW —
только автобизнес: долги банка (кредиты клиентам, лизинг) обеспечены этими кредитами и в счёт не идут. Цифра компании.</dd>
<dt>Запасы в днях</dt><dd>Запасы на складе делить на себестоимость за 12 мес. и умножить на 365: на сколько дней продаж
лежит товара. Рост без роста продаж — машины/детали не уходят, деньги заморожены.</dd>
<dt>Продажи машин</dt><dd>VW — поставки клиентам группы, BMW — поставки клиентам (deliveries), тыс. шт. за 12 мес.</dd>
<dt>Пунктир «пересчёт базы»</dt><dd>Отчёт пересчитал прошлый год на новую основу (отделение бизнеса, смена правил).
Слева и справа от него — разные компании в цифрах.</dd>
<dt>Цифры</dt><dd>Как были опубликованы в день отчёта. Явные ошибки чтения исправлены по столбцу сравнения следующего
отчёта или выброшены — список внизу страницы.</dd>
</dl></details>
"""

CSS2 = ".ch .rb{stroke:#c78bff;stroke-dasharray:3 3;stroke-width:1.2;opacity:.8}"


def mark_rebase(svg, dates, x0, x1, h):
    """Добавить пунктир «пересчёт базы» на готовый svg."""
    if not dates or "<svg" not in svg:
        return svg
    from de_cards_html import xmap
    X = xmap(x0, x1)
    add = "".join(f'<line x1="{X(d2f(d)):.1f}" x2="{X(d2f(d)):.1f}" y1="18" y2="{h - 18}" class="rb">'
                  f'<title>{d}: пересчёт базы прошлого года</title></line>' for d in dates)
    return svg.replace("</svg>", add + "</svg>")


def fmt(v, nd=1, unit=""):
    return "—" if v is None else f"{v:,.{nd}f}{unit}".replace(",", " ")


def main():
    con = sqlite3.connect(os.path.join(AUTO, "fundamentals.db"))
    EV = load_events()
    x0, x1 = 2015.0, 2027.0
    summary, cards, check = [], [], {}
    for tk, name, about in COS:
        rows = rows_of(con, tk)
        norm_units(rows, tk)
        rows = clean(rows, tk)
        rev = ltm(rows, "revenue")
        base = {d: rb for d, _, rb in rev if rb}
        ebit = dict((d, v) for d, v, _ in ltm(rows, "ebit", base))
        cos = dict((d, v) for d, v, _ in ltm(rows, "cost_of_sales", base))
        K, U = (1, "млн €") if tk in SMALL else (1000, "млрд €")
        fcf = [(d, v / K) for d, v, _ in ltm(rows, "co_ind_fcf", base)]
        units = [(d, v) for d, v, _ in ltm(rows, "co_units")] if tk in HAS_BANK else []
        rebased, was = [], False   # пунктир — только на первой точке каждой серии пересчётов
        for d, _, rb in rev:
            if rb and not was:
                rebased.append(d)
            was = bool(rb)
        revb = [(d, v / 1000) for d, v, _ in rev]
        revc = [(d, v / K) for d, v, _ in rev]
        margin = [(d, 100 * ebit[d] / v) for d, v, _ in rev if d in ebit and v > 0]
        nc, ours = net_cash(rows, tk)
        nc = [(d, v / K) for d, v in nc]
        invs = inst(rows, "inventories")
        days = [(d, invs[d] / (cos[d] / 365)) for d in sorted(invs) if cos.get(d, 0) > 0]
        bad_days = [x for x in days if not 20 < x[1] < 400]
        for d, v in bad_days:
            LOG.append(f"{tk} запасы в днях {d}: {v:,.0f} — вне 20–400, не показаны")
        days = [x for x in days if 20 < x[1] < 400]
        px = load_px(tk)
        evs = sorted(EV.get(tk, []), key=lambda e: e["date"])
        check[tk] = dict(rev=dict(revb), margin=dict(margin))
        # сводка
        L = lambda s: s[-1] if s else (None, None)
        peak = max(margin, key=lambda x: x[1]) if margin else (None, None)
        summary.append(
            f'<tr><td><a href="#{tk}">{name}</a></td><td class="n">{fmt(L(revb)[1])}</td>'
            f'<td class="n">{fmt(L(margin)[1], 1, " %")}</td><td class="n small muted">{fmt(peak[1], 1, " %")} '
            f'({(peak[0] or "")[:7]})</td><td class="n">{fmt((L(fcf)[1] or 0) * K / 1000, 2)}</td><td class="n">{fmt((L(nc)[1] or 0) * K / 1000, 2)}</td>'
            f'<td class="n">{fmt(L(days)[1], 0)}</td><td class="small muted">{(L(revb)[0] or "")}</td></tr>')
        c = [f'<h2 id="{tk}">{name} <span class="muted small">{tk} · {html.escape(about)}</span></h2>']
        if px:
            c.append(chart("Цена акции, € (лог. шкала)", [(px, "#e8e6e3", "закрытие")], x0, x1, evs, h=150, log=True))
        else:
            c.append('<div class="nodata">Цена акции: нет данных — Leoni снята с биржи в 2023 (StaRUG-реструктуризация, '
                     'акционеры обнулены), у Yahoo истории нет.</div>')
        h = 130
        c.append(mark_rebase(chart(f"Выручка за 12 мес., {U}", [(revc, "#6aa9ff", "выручка")], x0, x1, evs), rebased, x0, x1, h))
        c.append(mark_rebase(chart("Маржа EBIT за 12 мес., %", [(margin, "#ff8a5c", "EBIT / выручка")], x0, x1, evs,
                                   ref=(0, "0")), rebased, x0, x1, h))
        c.append(chart(f"FCF без банка, 12 мес., {U}", [(fcf, "#3ecf8e", "по отчёту компании")],
                       x0, x1, evs, ref=(0, "0")))
        c.append(chart(f"Чистые деньги (+) / долг (−), {U}",
                       [(nc, "#c78bff", "по отчёту компании" + (" (автобизнес)" if tk in HAS_BANK else ""))]
                       + ([] if tk in HAS_BANK else [([(d, v / K) for d, v in ours], "#6aa9ff", "наш расчёт")]),
                       x0, x1, evs, ref=(0, "0")))
        c.append(mark_rebase(chart("Запасы в днях себестоимости", [(days, "#ffd08a", "дней")], x0, x1, evs),
                             rebased, x0, x1, h))
        if units:
            c.append(chart("Продажи машин за 12 мес., тыс. шт.", [(units, "#e8e6e3", "поставки")], x0, x1, evs))
        if rebased:
            c.append(f'<p class="small muted">Пересчёт базы прошлого года: {", ".join(rebased)} — ряд «до» и «после» '
                     'описывает разный периметр компании.</p>')
        if not evs:
            c.append('<p class="small muted">Ad-hoc события ещё не собраны.</p>')
        cards.append("".join(c))
    log_html = "".join(f"<li>{html.escape(x)}</li>" for x in LOG)
    page = (f'<!doctype html><html lang="ru"><meta charset="utf-8"><title>Автопром Германии — карточки</title>'
            f'<style>{CSS}{CSS2}</style><main><h1>Автопром Германии: выручка, маржа, деньги, запасы</h1>'
            f'<p class="muted small">Учебный разбор метода, не инвестрекомендация. Собрано {date.today():%d.%m.%Y} '
            f'из 206 отчётов (база de/auto/fundamentals.db, чтец по адресам ячеек).</p>{TERMS}'
            '<table><tr><th>Компания</th><th>Выручка 12 мес., млрд €</th><th>Маржа EBIT</th><th>пик маржи</th>'
            '<th>FCF 12 мес., млрд €</th><th>Чистые деньги, млрд €</th><th>Запасы, дней</th><th>на дату</th></tr>'
            + "".join(summary) + "</table>" + "".join(cards)
            + f'<h2>Исправления данных ({len(LOG)})</h2><ul class="small muted">{log_html}</ul></main></html>')
    open(OUT, "w").write(page)
    print(OUT, len(cards), "карточек;", len(LOG), "исправлений")
    for x in LOG:
        print(" ", x)
    return check


if __name__ == "__main__":
    ck = main()
    if "--check" in sys.argv:
        for tk, d in ck.items():
            print(tk, {k: round(v, 2) for k, v in d["rev"].items() if k.endswith("12-31")})
            print(tk, {k: round(v, 1) for k, v in d["margin"].items() if k.endswith("12-31")})
