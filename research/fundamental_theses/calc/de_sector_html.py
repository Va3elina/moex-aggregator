"""Обзор отрасли «немецкие арендодатели»: сверху фон (ставки, цены жилья, акции против рынка), снизу состояние
компаний (долг, покрытие процентов, переоценка портфеля, цена к NTA) — серые линии по компаниям и чёрная медиана.

  python3 calc/de_sector_html.py   → de/sector.html (локально, в git не идёт)
Данные: de/fundamentals.db (как опубликовано, first_published), de/macro/*.csv (ЕЦБ, Bundesbank), de/macro/px/*.csv.
"""
import csv, html, math, os, sqlite3, statistics
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
DE = os.path.join(os.path.dirname(HERE), "de")
OUT = os.path.join(DE, "sector.html")
# PAT — управляющая компания, INS — девелопер: их долг и аренда не про то же самое → в «состоянии» не участвуют
STATE = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "AOX", "TLG", "DKG"]
PRICED = ["VNA", "LEG", "TEG", "DWNI", "GYC", "AT1", "ADJ", "HABA", "DEQ", "BRNK", "DMRE", "DKG"]
X0, X1 = 2005.0, 2027.0


def d2f(s):
    y, m, d = int(s[:4]), int(s[5:7]), int(s[8:10]) if len(s) >= 10 else 15
    return y + (date(y, m, d).timetuple().tm_yday - 1) / 365.25


def read(fn):
    return list(csv.DictReader(open(os.path.join(DE, "macro", fn))))


def px(tk):
    p = os.path.join(DE, "macro", "px", f"{tk}.csv")
    return [(r["date"], float(r["close"]), float(r["adjclose"])) for r in csv.DictReader(open(p))
            if r["close"] not in ("", "nan") and r["adjclose"] not in ("", "nan")]


# ---------- данные ----------
def macro():
    dfr = [(r["date"], float(r["value"])) for r in read("dfr.csv")][::7]
    de10 = [(r["date"] + "-15", float(r["value"])) for r in read("de10_m.csv")]
    q = {"Q1": "02-15", "Q2": "05-15", "Q3": "08-15", "Q4": "11-15"}
    house = [(r["date"][:4] + "-" + q[r["date"][5:]], float(r["value"])) for r in read("house_de_q.csv")]
    return dfr, de10, house


def sector_index():
    """Равновзвешенный индекс 12 компаний с дивидендами: в начале каждого года поровну денег в каждую торгуемую
    компанию, внутри года — держим (без ежедневной перебалансировки, она на волатильных мелких бумагах раздувает итог)."""
    P = {tk: {d[:10]: a for d, _, a in px(tk) if a > 0} for tk in PRICED}
    days = sorted({d for p in P.values() for d in p})
    idx, lvl = [], 100.0
    for y in range(int(days[0][:4]), int(days[-1][:4]) + 1):
        yd = [d for d in days if d[:4] == str(y)]
        start = {tk: next((p[d] for d in yd if d in p), None) for tk, p in P.items()}
        start = {tk: v for tk, v in start.items() if v and any(d in P[tk] for d in yd[-20:])}
        if len(start) < 3:
            continue
        last = dict(start)
        for d in yd[::5] + [yd[-1]]:
            for tk in start:
                if d in P[tk]:
                    last[tk] = P[tk][d]
            idx.append((d, lvl * sum(last[tk] / start[tk] for tk in start) / len(start)))
        lvl = idx[-1][1]
    return idx


def rebase(series, start):
    base = next(v for d, v in series if d >= start)
    return [(d, 100 * v / base) for d, v in series if d >= start]


def state(con):
    """{метрика: {компания: [(дата, значение)]}}"""
    out = {"ltv": {}, "icr": {}, "reval": {}, "pnta": {}}
    for tk in STATE:
        F = {}
        for f, st, en, ins, v, src in con.execute(
                "select field, start, end, instant, value, source from first_published where company=? "
                "order by case source when 'esef' then 0 else 1 end", (tk,)):
            if ins:
                F.setdefault(f, {}).setdefault(ins, v)
            elif st and en and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380:
                F.setdefault(f + "_y", {}).setdefault(en, v)
        out["ltv"][tk] = [(d, v) for d, v in sorted(F.get("co_ltv", {}).items()) if 5 < v < 120]
        icr = []
        for d, r in sorted(F.get("rental_income_y", {}).items()):
            i = F.get("interest_expense_y", {}).get(d)
            if r and i and i > 0 and r / i < 40:
                icr.append((d, r / i))
        out["icr"][tk] = icr
        rv = []
        ips = F.get("investment_property", {})
        for d, fv in sorted(F.get("fair_value_change_y", {}).items()):
            prev = str(int(d[:4]) - 1) + d[4:]
            ip = ips.get(prev)
            if ip and ip > 0 and abs(fv / ip) < 0.5:
                rv.append((d, 100 * fv / ip))
        out["reval"][tk] = rv
        if tk in PRICED:
            p = {d[:10]: c for d, c, _ in px(tk)}
            days = sorted(p)
            pn = []
            for d, nta in sorted(F.get("co_nta_per_share", {}).items()):
                k = next((x for x in days if x >= d), None)
                if nta and nta > 0 and k and (date.fromisoformat(k) - date.fromisoformat(d)).days < 10:
                    v = p[k] / nta
                    if 0.05 < v < 5:
                        pn.append((d, v))
            out["pnta"][tk] = pn
    return out


def median_by(per_co, key):
    """Медиана по периоду (key(date) → корзина), если в корзине ≥ 4 компании."""
    b = {}
    for tk, pts in per_co.items():
        seen = {}
        for d, v in pts:
            seen[key(d)] = (d, v)
        for k, (d, v) in seen.items():
            b.setdefault(k, []).append(v)
    return [(k, statistics.median(v), len(v)) for k, v in sorted(b.items()) if len(v) >= 4]


def qkey(d):
    m = int(d[5:7])
    return f"{d[:4]}-{(m - 1) // 3 * 3 + 3:02d}-28"


def ykey(d):
    return f"{d[:4]}-12-31"


# ---------- SVG, одноцветный ----------
W, PL, PR = 980, 56, 70


def X(t):
    return PL + (t - X0) / (X1 - X0) * (W - PL - PR)


def chart(title, lines, h=170, log=False, ref=None, unit="", note=""):
    """lines: [(pts, stroke, width, label|None)] — label подписывается справа у последней точки."""
    vals = [v for pts, *_ in lines for d, v in pts if X0 <= d2f(d) <= X1]
    lo, hi = min(vals), max(vals)
    if ref is not None:
        lo, hi = min(lo, ref), max(hi, ref)
    f = (lambda v: math.log(v)) if log else (lambda v: v)
    lo, hi = f(lo), f(hi)
    pad = (hi - lo) * 0.06 or 1
    lo, hi = lo - pad, hi + pad
    top, bot = 22, h - 20
    Y = lambda v: bot - (f(v) - lo) / (hi - lo) * (bot - top)
    s = [f'<svg viewBox="0 0 {W} {h}"><text x="{PL}" y="13" class="t">{html.escape(title)}</text>'
         f'<text x="{W - PR}" y="13" class="n" text-anchor="end">{html.escape(note)}</text>']
    for y in range(int(X0), int(X1) + 1):
        s.append(f'<line x1="{X(y):.1f}" x2="{X(y):.1f}" y1="{top}" y2="{bot}" class="g"/>')
        if y % 2 == 0:
            s.append(f'<text x="{X(y):.1f}" y="{h - 5}" class="a" text-anchor="middle">{y}</text>')
    for k in range(5):
        v = lo + (hi - lo) * k / 4
        vv = math.exp(v) if log else v
        s.append(f'<text x="{PL - 5}" y="{Y(vv) + 3:.1f}" class="a" text-anchor="end">{vv:,.{0 if abs(vv) >= 10 else 1}f}{unit}</text>')
    if ref is not None:
        s.append(f'<line x1="{PL}" x2="{W - PR}" y1="{Y(ref):.1f}" y2="{Y(ref):.1f}" class="r"/>')
    for pts, col, wd, lab in lines:
        pts = [(d2f(d), v) for d, v in pts if X0 <= d2f(d) <= X1]
        if not pts:
            continue
        s.append(f'<polyline points="{" ".join(f"{X(t):.1f},{Y(v):.1f}" for t, v in pts)}" fill="none" '
                 f'stroke="{col}" stroke-width="{wd}"/>')
        if lab:
            t, v = pts[-1]
            s.append(f'<text x="{X(t) + 4:.1f}" y="{Y(v) + 3:.1f}" class="l" fill="{col}">{html.escape(lab)}</text>')
    s.append("</svg>")
    return "".join(s)


def panel(title, per_co, med, unit="", ref=None, note=""):
    lines = [(pts, "#c9c9c9", 0.8, None) for pts in per_co.values() if pts]
    lines.append(([(d, v) for d, v, _ in med], "#111", 2.2, "медиана"))
    return chart(title, lines, ref=ref, unit=unit, note=note)


CSS = """body{font:14px/1.5 -apple-system,Segoe UI,Roboto,sans-serif;margin:0;background:#fff;color:#111}
main{max-width:1000px;margin:0 auto;padding:20px}h1{font-size:21px;margin:0 0 4px}
h2{font-size:15px;margin:28px 0 2px;text-transform:uppercase;letter-spacing:.04em;color:#555}
p{margin:4px 0}.m{color:#777;font-size:12px}svg{width:100%;height:auto;display:block;margin:6px 0 10px}
svg .t{font-size:12px;font-weight:600;fill:#111}svg .n{font-size:11px;fill:#888}svg .a{font-size:10px;fill:#888}
svg .l{font-size:10px}svg .g{stroke:#f0f0f0}svg .r{stroke:#999;stroke-dasharray:3 3}
table{border-collapse:collapse;font-size:12px;margin:8px 0}td,th{padding:2px 8px;text-align:right;border-bottom:1px solid #eee}
th:first-child,td:first-child{text-align:left}th{color:#777;font-weight:500}"""


def main():
    con = sqlite3.connect(os.path.join(DE, "fundamentals.db"))
    dfr, de10, house = macro()
    idx = sector_index()
    dax = [(d, a) for d, _, a in px("dax")][::5]
    start = "2005-01-03"
    S = state(con)
    med = {"ltv": median_by(S["ltv"], qkey), "icr": median_by(S["icr"], ykey),
           "reval": median_by(S["reval"], ykey), "pnta": median_by(S["pnta"], qkey)}

    top = [chart("Ставка ЕЦБ по депозитам и доходность 10-летних облигаций Германии, %",
                 [(dfr, "#111", 1.8, "ставка ЕЦБ"), (de10, "#999", 1.2, "Bund 10 лет")], ref=0),
           chart("Цены жилья в Германии, индекс (2021 = 100)", [(house, "#111", 1.8, None)],
                 note="Bundesbank, квартально"),
           chart(f"Акции: немецкие арендодатели против DAX, с дивидендами, {start[:4]} = 100 (лог. шкала)",
                 [(rebase(dax, start), "#999", 1.2, "DAX"), (rebase(idx, start), "#111", 1.8, "арендодатели")],
                 log=True, note="арендодатели — 12 компаний, равные веса")]
    bot = [panel("Долг к стоимости недвижимости (LTV), % — как считает компания", S["ltv"], med["ltv"], " %", ref=50,
                 note="пунктир — 50 %"),
           panel("Покрытие процентов арендой, × — годовая аренда / проценты", S["icr"], med["icr"], "×", ref=2,
                 note="пунктир — 2×"),
           panel("Переоценка портфеля за год, % от стоимости на начало года", S["reval"], med["reval"], " %", ref=0,
                 note="Hamborner, Branicks, Deutsche Konsum — по себестоимости, не переоценивают"),
           panel("Цена акции к NTA (балансовой стоимости на акцию по EPRA)", S["pnta"], med["pnta"], "", ref=1,
                 note="1 = рынок верит оценке портфеля")]

    # таблица по годам: медианы на конец года
    def at_year(m, y):
        xs = [(k, v, n) for k, v, n in m if k[:4] == str(y)]
        return xs[-1] if xs else None
    rate = {}
    for d, v in dfr:
        rate[d[:4]] = v
    rows = []
    for y in range(2008, 2027):
        cells = [f"{rate.get(str(y), 0):.2f}"]
        for k, fmt in (("ltv", "{:.0f} %"), ("icr", "{:.1f}×"), ("reval", "{:+.1f} %"), ("pnta", "{:.2f}")):
            r = at_year(med[k], y)
            cells.append(f'{fmt.format(r[1])} <span class="m">({r[2]})</span>' if r else "—")
        rows.append(f"<tr><td>{y}</td>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>")
    table = ("<table><tr><th>Год</th><th>Ставка ЕЦБ на конец года</th><th>LTV</th><th>Покрытие процентов</th>"
             "<th>Переоценка за год</th><th>Цена / NTA</th></tr>" + "".join(rows) + "</table>"
             '<p class="m">Медианы по компаниям, в скобках — сколько компаний. LTV и цена/NTA — на последний отчёт года, '
             "покрытие и переоценка — по годовому отчёту.</p>")

    page = (f'<!doctype html><html lang="ru"><meta charset="utf-8"><title>Немецкие арендодатели — отрасль</title>'
            f"<style>{CSS}</style><main><h1>Немецкие арендодатели: фон и состояние</h1>"
            f'<p class="m">Учебный разбор, не рекомендация. {date.today():%d.%m.%Y}. Цифры компаний — как опубликованы в день отчёта.</p>'
            "<h2>Фон</h2>" + "".join(top) +
            "<h2>Состояние компаний</h2>"
            '<p class="m">Серые линии — 14 компаний (без Patrizia и Instone: управляющая и девелопер), чёрная — медиана '
            "(если отчиталось ≥ 4 компаний).</p>" + "".join(bot) + "<h2>По годам</h2>" + table + "</main></html>")
    open(OUT, "w").write(page)
    print(OUT)
    for k in med:
        print(k, [(a[:4], round(b, 2), n) for a, b, n in med[k]][-12:])


if __name__ == "__main__":
    main()
