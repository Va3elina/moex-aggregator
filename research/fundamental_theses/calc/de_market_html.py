"""«Сила рынка» немецкой недвижимости из отчётов компаний (не из цен акций): de/market.html (локально).

Сумма по 14 арендодателям (без Patrizia и Instone) по годовым отчётам, как опубликованы:
  доходность портфеля = аренда / средняя стоимость недвижимости   против доходности 10-летних облигаций Германии
  цена долга          = процентные расходы / средний долг          против 5-летней ставки (новые деньги)
  переоценка, аренда на квартиру (жильё), пустующие площади, покрытие процентов.
Плюс арифметика «что будет, если весь долг перезанять по сегодняшним ставкам».
  python3 calc/de_market_html.py
"""
import csv, html, os, sqlite3, statistics, sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from de_sector_html import chart, CSS  # тот же одноцветный стиль, что у обзора отрасли

DE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "de")
OUT = os.path.join(DE, "market.html")
CO = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "AOX", "TLG", "DKG"]
RESI = ["VNA", "LEG", "TEG", "DWNI", "GYC", "ADJ"]
# пары «дочка — мать» одновременно в выборке: Deutsche Wohnen консолидирована Vonovia с 10.2021, GYC — Aroundtown
# с 2020 → не складывать дважды
DUP = {("DWNI", y) for y in range(2021, 2030)} | {("GYC", y) for y in range(2020, 2030)}


def con():
    return sqlite3.connect(os.path.join(DE, "fundamentals.db"))


def fy_table(c):
    """{(tk, год): {поле: значение}} по годовым отчётам; баланс — на конец того же года."""
    T = {}
    for tk in CO:
        ends = {}
        for f, st, en, ins, v, src in c.execute(
                "select field, start, end, instant, value, source from first_published where company=? "
                "order by case source when 'esef' then 0 else 1 end", (tk,)):
            if not ins and st and en and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380:
                T.setdefault((tk, int(en[:4])), {"end": en}).setdefault(f, v)
                ends[int(en[:4])] = en
        for f, ins, v in c.execute("select field, instant, value from first_published where company=? and instant!='' "
                                   "order by case source when 'esef' then 0 else 1 end", (tk,)):
            y = int(ins[:4])
            if ends.get(y) == ins:
                T[(tk, y)].setdefault("b_" + f, v)
    return T


def macro(fn, monthly=False):
    rows = list(csv.DictReader(open(os.path.join(DE, "macro", fn))))
    by = {}
    for r in rows:
        by.setdefault(int(r["date"][:4]), []).append(float(r["value"]))
    return {y: statistics.mean(v) for y, v in by.items()}, [(r["date"] if not monthly else r["date"] + "-15",
                                                            float(r["value"])) for r in rows][::(1 if monthly else 7)]


def agg(T, years):
    """Медианы по компаниям (а не суммы): компании в разные годы называют арендой то чистую аренду, то с коммунальными
    платежами (LEG 2023: 834, 2024: 1 303) — сумма скачет от одной смены строки, медиана почти нет."""
    out = {}
    for y in years:
        ys, cs, ic, rv = [], [], [], []
        for tk in CO:
            if (tk, y) in DUP:
                continue
            a, b = T.get((tk, y)), T.get((tk, y - 1))
            if not a or not b:
                continue
            ip1, ip_0 = a.get("b_investment_property"), b.get("b_investment_property")
            d1 = (a.get("b_long_term_debt") or 0) + (a.get("b_current_debt") or 0)
            d0 = (b.get("b_long_term_debt") or 0) + (b.get("b_current_debt") or 0)
            r, i = a.get("rental_income"), a.get("interest_expense")
            if ip1 and ip_0 and r:
                yld = r / ((ip1 + ip_0) / 2)
                if 0.03 < yld < 0.10:  # вне коридора — сбой чтения или смена определения
                    ys.append(100 * yld)
            if i and d1 and d0 and 0.003 < i / ((d1 + d0) / 2) < 0.12:
                cs.append(100 * i / ((d1 + d0) / 2))
            if r and i and 0.5 < r / i < 40:
                ic.append(r / i)
            if a.get("fair_value_change") is not None and ip_0 and abs(a["fair_value_change"] / ip_0) < 0.5:
                rv.append(100 * a["fair_value_change"] / ip_0)
        med = lambda v: statistics.median(v) if len(v) >= 4 else None
        if med(ys) and med(cs):
            out[y] = {"n": min(len(ys), len(cs)), "yield": med(ys), "cod": med(cs), "icr": med(ic), "reval": med(rv)}
    return out


def rent_per_unit(T, c):
    """Аренда на квартиру, рост год к году (медиана по жилым компаниям) — грубая замена «органическому» росту аренды."""
    g = {}
    for tk in RESI:
        units = {}
        for ins, v in c.execute("select instant, value from first_published where company=? and field='co_units' "
                                "and instant!=''", (tk,)):
            units.setdefault(ins, v)
        for y in range(2008, 2027):
            a, b = T.get((tk, y)), T.get((tk, y - 1))
            if not a or not b or not a.get("rental_income") or not b.get("rental_income"):
                continue
            u1, u0 = units.get(a["end"]), units.get(b["end"])
            if u1 and u0 and u1 > 1000 and u0 > 1000:
                x = (a["rental_income"] / u1) / (b["rental_income"] / u0) - 1
                if -0.1 < x < 0.2:
                    g.setdefault(y, []).append(100 * x)
    return {y: statistics.median(v) for y, v in g.items() if len(v) >= 3}


def vacancy(c):
    by = {}
    for tk in CO:
        last = {}
        for ins, v in c.execute("select instant, value from first_published where company=? and field='co_vacancy' "
                                "and instant!=''", (tk,)):
            if 0 < v < 40:
                last[int(ins[:4])] = v  # последний отчёт года
        for y, v in last.items():
            by.setdefault(y, []).append(v)
    return {y: statistics.median(v) for y, v in by.items() if len(v) >= 4}


def main():
    c = con()
    T = fy_table(c)
    A = agg(T, range(2008, 2027))
    b10y, b10 = macro("de10_m.csv", monthly=True)
    y5y, y5 = macro("yc5.csv")
    dfry, dfr = macro("dfr.csv")
    rpu = rent_per_unit(T, c)
    vac = vacancy(c)
    yrs = sorted(A)
    pt = lambda key: [(f"{y}-12-31", A[y][key]) for y in yrs if A[y][key] is not None]
    last = yrs[-1]
    L = A[last]

    # --- арифметика «если ставки останутся такими» (диапазоны, а не одна цифра) ---
    b10_now, y5_now = b10[-1][1], y5[-1][1]
    pre = [y for y in yrs if 2014 <= y <= 2021]
    spread_hist = statistics.mean(A[y]["yield"] - b10y[y] for y in pre)
    spread_now = L["yield"] - b10y[last]
    scen = [("Доходность портфелей (аренда / стоимость), медиана " + str(last), f"{L['yield']:.2f} %"),
            ("Доходность 10-летних облигаций Германии, сейчас", f"{b10_now:.2f} %"),
            ("Разница сейчас", f"{spread_now:+.2f} п.п."),
            (f"Разница в среднем {pre[0]}–{pre[-1]} (эпоха нулевых ставок)", f"{spread_hist:+.2f} п.п.")]
    for sp in (spread_now, spread_now + 1, spread_now + 2):
        yld = b10_now + sp
        lab = "та же, что в " + str(last) if sp == spread_now else f"шире на {sp - spread_now:.0f} п.п."
        scen.append((f"Разница {sp:.1f} п.п. ({lab}) при сегодняшних облигациях → доходность {yld:.1f} %, стоимость при той же аренде",
                     f"{100 * (L['yield'] / yld - 1):+.0f} %"))
    scen.append(("Цена долга сейчас (проценты / средний долг), медиана", f"{L['cod']:.2f} %"))
    scen.append(("Покрытие процентов арендой сейчас, медиана", f"{L['icr']:.1f}×"))
    for add in (1.0, 2.0, 3.0):
        nc = y5_now + add
        scen.append((f"Весь долг перезанят по 5-летней ставке {y5_now:.1f} % + {add:.0f} п.п. = {nc:.1f} % → покрытие",
                     f"{L['icr'] * L['cod'] / nc:.1f}×"))

    top = [chart("Доходность портфелей (аренда / стоимость) против 10-летних облигаций Германии, %",
                 [(pt("yield"), "#111", 2, "портфели"), (b10, "#999", 1.2, "Bund 10 лет"), (dfr, "#ccc", 1, "ставка ЕЦБ")],
                 ref=0, note="медиана по компаниям, годовые отчёты"),
           chart("Цена долга компаний (проценты / средний долг) против 5-летней ставки, %",
                 [(pt("cod"), "#111", 2, "цена долга"), (y5, "#999", 1.2, "ставка 5 лет")], ref=0),
           chart("Покрытие процентов арендой, × (медиана)", [(pt("icr"), "#111", 2, None)], ref=2),
           chart("Переоценка портфелей за год, % (медиана)", [(pt("reval"), "#111", 2, None)], ref=0),
           chart("Пустующие площади, % (медиана)", [([(f"{y}-12-31", v) for y, v in sorted(vac.items())], "#111", 2, None)])]
    rows = "".join(
        f"<tr><td>{y}</td><td>{A[y]['n']}</td><td>{A[y]['yield']:.2f}</td><td>{b10y.get(y, float('nan')):.2f}</td>"
        f"<td>{A[y]['yield'] - b10y.get(y, 0):+.2f}</td><td>{A[y]['cod']:.2f}</td><td>{y5y.get(y, float('nan')):.2f}</td>"
        f"<td>{A[y]['icr']:.1f}</td><td>{'' if A[y]['reval'] is None else f'{A[y]['reval']:+.1f}'}</td>"
        f"<td>{'' if y not in rpu else f'{rpu[y]:+.1f}'}</td><td>{'' if y not in vac else f'{vac[y]:.1f}'}</td></tr>"
        for y in yrs)
    table = ("<table><tr><th>Год</th><th>Компаний</th><th>Доходн. портфеля %</th><th>Bund 10 %</th><th>Разница</th>"
             "<th>Цена долга %</th><th>Ставка 5 лет %</th><th>Покрытие ×</th><th>Переоценка %</th><th>Аренда/кв. %</th>"
             "<th>Пустует %</th></tr>" + rows + "</table>")
    sc = "<table>" + "".join(f"<tr><td>{html.escape(a)}</td><td>{b}</td></tr>" for a, b in scen) + "</table>"
    page = (f'<!doctype html><html lang="ru"><meta charset="utf-8"><title>Недвижимость Германии — сила рынка по отчётам</title>'
            f"<style>{CSS}</style><main><h1>Недвижимость Германии: сила рынка по отчётам компаний</h1>"
            f'<p class="m">Учебный разбор, не прогноз и не рекомендация. {date.today():%d.%m.%Y}. 14 арендодателей, медианы по '
            "годовым отчётам как опубликованы; Deutsche Wohnen с 2021 и Grand City с 2020 не складываются дважды "
            "(они внутри Vonovia и Aroundtown).</p>"
            "<h2>Доходы против ставок</h2>" + "".join(top[:3]) +
            "<h2>Стоимость и аренда</h2>" + "".join(top[3:]) +
            f"<h2>Арифметика: что если ставки останутся такими</h2>{sc}"
            '<p class="m">Это расчёт «при прочих равных», не прогноз: аренда растёт, долг перезанимается не сразу '
            "(средний срок 6–8 лет), а разница 2010–2021 — эпоха нулевых ставок.</p>"
            f"<h2>По годам</h2>{table}</main></html>")
    open(OUT, "w").write(page)
    print(OUT)
    for y in yrs:
        a = A[y]
        print(y, a["n"], f"yield {a['yield']:.2f} b10 {b10y.get(y, 0):.2f} cod {a['cod']:.2f} y5 {y5y.get(y, 0):.2f} "
              f"icr {a['icr']:.1f} reval {a['reval']} rpu {rpu.get(y)} vac {vac.get(y)}")
    for a, b in scen:
        print(" ", a, b)


if __name__ == "__main__":
    main()
