"""Карточки компаний одной страницей: de/cards.html (локально, в git не идёт — de/.gitignore).

Для каждой компании на одной шкале времени:
  цена акции · долг к стоимости недвижимости (LTV) · покрытие процентов арендой · сколько лет аренды в чистом долге,
  и поверх всех графиков — ad-hoc события (de/events/adhoc_labeled.tsv): долговые — красные, прочие плохие — оранжевые,
  хорошие — зелёные.
Цифры — как были опубликованы в день отчёта (вид first_published), без поздних пересчётов.

  python3 calc/de_cards_html.py            → de/cards.html
"""
import csv, html, math, os, sqlite3
from datetime import date

HERE = os.path.dirname(os.path.abspath(__file__))
DE = os.path.join(os.path.dirname(HERE), "de")
OUT = os.path.join(DE, "cards.html")
COST_MODEL = {"HABA", "BRNK", "DKG"}   # недвижимость по себестоимости → наш LTV завышен, смотреть LTV компании
EV_ALIAS = {"ADJ": ["ADJ", "ADJ_RE"]}  # у Adler Group — и история дочки ADLER Real Estate
DEBT_NAMES = {"DEFAULT": "неплатёж", "RESTRUCT": "реструктуризация долга", "RESCUE_EQUITY": "спасительная допэмиссия",
              "RATING_CUT": "рейтинг −2 ступени", "DIV_CUT_DEBT": "дивиденд отменён ради баланса",
              "DELIST_DISTRESS": "делистинг из-за проблем", "HYBRID_DEFER": "отказ от колла гибрида",
              "COVENANT": "ковенанты"}


def d2f(s):
    y, m, d = map(int, s[:10].split("-"))
    return y + (date(y, m, d).timetuple().tm_yday - 1) / 365.25


def load_fund(con, co):
    """{field: {date: value}} по своим (own=1) фактам; баланс — все отчёты, потоки — только годовые."""
    out = {}
    q = ("select field, start, end, instant, value, source from first_published where company=? "
         "order by case source when 'esef' then 0 else 1 end")
    for f, st, en, ins, v, src in con.execute(q, (co,)):
        if ins:
            dt = ins
        elif st and en and 350 <= (date.fromisoformat(en) - date.fromisoformat(st)).days <= 380:
            dt = en
        else:
            continue
        out.setdefault(f, {}).setdefault(dt, v)
    return out


def series(F):
    g = lambda f, d: F.get(f, {}).get(d)
    dates = sorted(set(F.get("long_term_debt", {})) & set(F.get("investment_property", {})))
    ltv, nd = [], {}
    for d in dates:
        debt = (g("long_term_debt", d) or 0) + (g("current_debt", d) or 0)
        n = debt - (g("cash_and_equiv", d) or 0)
        nd[d] = n
        ip = g("investment_property", d)
        if ip and ip > 0 and 0 < n / ip < 1.5:
            ltv.append((d, 100 * n / ip))
    co_ltv = [(d, v) for d, v in sorted(F.get("co_ltv", {}).items()) if 0 < v < 120]
    cov, yrs = [], []
    for d, r in sorted(F.get("rental_income", {}).items()):
        i = g("interest_expense", d)
        if r and i and i > 0:
            cov.append((d, r / i))
        if r and r > 0 and d in nd:
            yrs.append((d, nd[d] / r))
    return ltv, co_ltv, cov, yrs


def load_px(tk):
    p = os.path.join(DE, "macro", "px", f"{tk}.csv")
    if not os.path.exists(p):
        return []
    rows = [(r["date"], float(r["close"])) for r in csv.DictReader(open(p)) if r["close"] not in ("", "nan")]
    return rows[::5]  # раз в неделю хватает для картинки


def load_events():
    p = os.path.join(DE, "events", "adhoc_labeled.tsv")
    ev = {}
    for r in csv.DictReader(open(p), delimiter="\t"):
        ev.setdefault(r["ticker"], []).append(r)
    return ev


# ---------- SVG ----------
W, PADL, PADR = 980, 52, 12


def xmap(x0, x1):
    return lambda t: PADL + (t - x0) / (x1 - x0) * (W - PADL - PADR)


def chart(title, lines, x0, x1, evs, h=130, log=False, ref=None, unit=""):
    """lines: [(points[(date,val)], color, label)]; ref: горизонтальная линия-ориентир (значение, подпись)."""
    X = xmap(x0, x1)
    vals = [v for pts, _, _ in lines for _, v in pts]
    if not vals:
        return f'<div class="nodata">{html.escape(title)}: нет данных</div>'
    lo, hi = min(vals), max(vals)
    if ref:
        lo, hi = min(lo, ref[0]), max(hi, ref[0])
    if log:
        lo, hi = math.log(max(lo, 1e-3)), math.log(hi)
    pad = (hi - lo) * 0.08 or 1
    lo, hi = lo - pad, hi + pad
    top, bot = 18, h - 18
    Y = lambda v: bot - ((math.log(max(v, 1e-3)) if log else v) - lo) / (hi - lo) * (bot - top)
    s = [f'<svg viewBox="0 0 {W} {h}" class="ch">', f'<text x="{PADL}" y="12" class="t">{html.escape(title)}</text>']
    for y in range(math.ceil(x0), int(x1) + 1):
        xx = X(y)
        s.append(f'<line x1="{xx:.1f}" x2="{xx:.1f}" y1="{top}" y2="{bot}" class="g"/>')
        if y % 2 == 0 or x1 - x0 < 12:
            s.append(f'<text x="{xx:.1f}" y="{h - 4}" class="ax" text-anchor="middle">{y}</text>')
    for k in range(5):  # подписи оси Y
        v = lo + (hi - lo) * k / 4
        vv = math.exp(v) if log else v
        s.append(f'<text x="{PADL - 4}" y="{Y(vv) + 3:.1f}" class="ax" text-anchor="end">{vv:,.{0 if abs(vv) >= 10 else 1}f}{unit}</text>')
    for e in evs:
        t = d2f(e["date"])
        if not x0 <= t <= x1:
            continue
        cls = "evd" if e["debt_code"] else ("evn" if e["direction"] == "neg" else "evp" if e["direction"] == "pos" else None)
        if cls:
            s.append(f'<line x1="{X(t):.1f}" x2="{X(t):.1f}" y1="{top}" y2="{bot}" class="{cls}">'
                     f'<title>{e["date"]} {html.escape(e["note"])}</title></line>')
    if ref:
        s.append(f'<line x1="{PADL}" x2="{W - PADR}" y1="{Y(ref[0]):.1f}" y2="{Y(ref[0]):.1f}" class="ref"/>'
                 f'<text x="{W - PADR}" y="{Y(ref[0]) - 3:.1f}" class="ax" text-anchor="end">{html.escape(ref[1])}</text>')
    lx = PADL + 260
    for pts, col, lab in lines:
        pts = [(d2f(d), v) for d, v in pts if x0 <= d2f(d) <= x1]
        if not pts:
            continue
        path = " ".join(f"{X(t):.1f},{Y(v):.1f}" for t, v in pts)
        s.append(f'<polyline points="{path}" fill="none" stroke="{col}" stroke-width="1.6"/>')
        if len(pts) < 40:
            s += [f'<circle cx="{X(t):.1f}" cy="{Y(v):.1f}" r="2" fill="{col}"><title>{v:,.2f}</title></circle>' for t, v in pts]
        s.append(f'<rect x="{lx}" y="5" width="10" height="3" fill="{col}"/><text x="{lx + 14}" y="11" class="ax">{html.escape(lab)}</text>')
        lx += 14 + 7 * len(lab) + 18
    s.append("</svg>")
    return "".join(s)


CSS = """
body{font:14px/1.45 -apple-system,Segoe UI,Roboto,sans-serif;margin:0;background:#111;color:#e8e6e3}
main{max-width:1020px;margin:0 auto;padding:16px}
h1{font-size:22px} h2{font-size:18px;margin:36px 0 4px;border-top:1px solid #333;padding-top:20px}
a{color:#ff8a5c} .muted{color:#999} .small{font-size:12px}
table{border-collapse:collapse;width:100%;margin:8px 0} td,th{padding:3px 6px;border-bottom:1px solid #2a2a2a;text-align:left;vertical-align:top}
th{color:#aaa;font-weight:500} td.n{text-align:right;font-variant-numeric:tabular-nums}
.ch{width:100%;height:auto;display:block;margin:2px 0}
.ch .t{fill:#ddd;font-size:12px;font-weight:600} .ch .ax{fill:#888;font-size:10px}
.ch .g{stroke:#262626} .ch .ref{stroke:#666;stroke-dasharray:4 3}
.ch .evd{stroke:#ff3b3b;stroke-width:2;opacity:.85} .ch .evn{stroke:#ff9f1c;stroke-width:1;opacity:.45}
.ch .evp{stroke:#3ecf8e;stroke-width:1;opacity:.35}
.nodata{color:#777;font-size:12px;padding:6px 0 6px 52px}
.tag{display:inline-block;padding:0 6px;border-radius:3px;font-size:12px}
.d{background:#5a1414;color:#ffb3b3} .ng{background:#4a3210;color:#ffd08a} .ps{background:#12402c;color:#9be8c4}
.legend span{margin-right:14px} details{margin:6px 0}
.terms dt{font-weight:600;margin-top:6px} .terms dd{margin:0 0 0 14px;color:#bbb}
"""

TERMS = """
<details><summary><b>Что на графиках (термины)</b></summary><dl class="terms">
<dt>LTV, loan-to-value — долг к стоимости недвижимости</dt><dd>Чистый долг (кредиты + облигации − деньги) делить на оценку
портфеля. 40 % — спокойно, 50 % — напряжённо, 60 %+ — банки и держатели облигаций начинают диктовать условия.
Две линии: «по отчёту» — как считает сама компания (у каждой своя формула), «наш» — одна формула для всех.</dd>
<dt>ICR, interest coverage ratio — покрытие процентов арендой</dt><dd>Годовая аренда делить на процентные расходы. 5× — проценты
съедают пятую часть аренды. Ниже 2× — на ремонт, налоги и персонал почти ничего не остаётся. Падает, когда старые дешёвые
кредиты рефинансируются под новую ставку — это и есть «копящаяся проблема» 2022–2024.</dd>
<dt>Чистый долг / аренда, лет</dt><dd>Сколько лет всей аренды нужно, чтобы погасить долг (без расходов). Около 15 — обычно
для жилья, 20+ — тяжело.</dd>
<dt>Вертикальные линии — ad-hoc (Ad-hoc-Mitteilung, Art. 17 MAR)</dt><dd>Обязательные немедленные сообщения компании.
<span style="color:#ff3b3b">Красная</span> — долговое событие (реструктуризация, отмена дивиденда ради баланса, спасительная
допэмиссия, неплатёж); <span style="color:#ff9f1c">оранжевая</span> — прочее плохое для акционера (снижен прогноз,
обесценение); <span style="color:#3ecf8e">зелёная</span> — хорошее. Тип определён по заголовку моделью — возможны ошибки.</dd>
<dt>Цифры</dt><dd>Как были опубликованы в день выхода отчёта, без поздних пересчётов. Баланс — из всех отчётов (квартал,
полугодие, год), аренда и проценты — только из годовых.</dd>
</dl></details>
"""


def last(pts):
    return pts[-1] if pts else (None, None)


def main():
    con = sqlite3.connect(os.path.join(DE, "fundamentals.db"))
    reg = list(csv.DictReader(open(os.path.join(DE, "companies.csv"))))
    EV = load_events()
    summary, cards = [], []
    for co in reg:
        tk = co["db_id"]
        F = load_fund(con, tk)
        ltv, co_ltv, cov, yrs = series(F)
        px = load_px(tk)
        evs = sorted([e for t in EV_ALIAS.get(tk, [tk]) for e in EV.get(t, [])], key=lambda e: e["date"])
        all_d = [d for d, _ in ltv + co_ltv + cov + px]
        if not all_d:
            continue
        x0 = max(math.floor(d2f(min(all_d))), 2005)
        x1 = 2027.0
        debt_ev = [e for e in evs if e["debt_code"]]
        neg_ev = [e for e in evs if e["direction"] == "neg" and not e["debt_code"]]
        # сводка
        ld, lv = last(co_ltv)
        cd, cv = last(cov)
        summary.append(f'<tr><td><a href="#{co["slug"]}">{html.escape(co["name"])}</a></td><td>{tk}</td>'
                       f'<td class="n">{f"{lv:.0f} %" if lv else "—"}</td><td class="muted small">{ld or ""}</td>'
                       f'<td class="n">{f"{cv:.1f}×" if cv else "—"}</td><td class="muted small">{cd[:4] if cd else ""}</td>'
                       f'<td class="n">{len(debt_ev)}</td><td class="small">{debt_ev[-1]["date"] if debt_ev else ""}</td></tr>')
        # карточка
        c = [f'<h2 id="{co["slug"]}">{html.escape(co["name"])} <span class="muted small">{tk} · {html.escape(co.get("subsector", ""))}'
             f' · {html.escape(co.get("index", ""))}</span></h2>']
        if tk in COST_MODEL:
            c.append('<p class="small muted">Недвижимость в балансе по себестоимости, а не по рынку → «наш» LTV завышен, '
                     'ориентир — LTV по отчёту компании.</p>')
        c.append(chart("Цена акции, € (лог. шкала)" if px else "Цена акции — нет данных",
                       [(px, "#e8e6e3", "закрытие")], x0, x1, evs, h=150, log=True))
        c.append(chart("LTV — долг к стоимости недвижимости, %", [(co_ltv, "#ff8a5c", "по отчёту компании"),
                                                                  (ltv, "#6aa9ff", "наш расчёт")],
                       x0, x1, evs, ref=(50, "50 %"), unit=""))
        c.append(chart("Покрытие процентов арендой, × (годовые)", [(cov, "#3ecf8e", "аренда / проценты")],
                       x0, x1, evs, ref=(2, "2×")))
        c.append(chart("Чистый долг / годовая аренда, лет", [(yrs, "#c78bff", "лет аренды")], x0, x1, evs,
                       ref=(20, "20 лет")))
        rows = [e for e in evs if e["debt_code"] or e["direction"] == "neg"]
        if rows:
            c.append(f'<details{" open" if debt_ev else ""}><summary>События: долговых {len(debt_ev)}, прочих плохих '
                     f'{len(neg_ev)} (всего ad-hoc {len(evs)})</summary><table>'
                     '<tr><th>Дата</th><th>Что</th><th>Заголовок (оригинал)</th></tr>')
            for e in reversed(rows):
                tag = (f'<span class="tag d">{DEBT_NAMES.get(e["debt_code"], e["debt_code"])}</span>' if e["debt_code"]
                       else '<span class="tag ng">плохо</span>')
                src = " · ADLER RE" if e["ticker"] == "ADJ_RE" else ""
                c.append(f'<tr><td class="small">{e["date"]} {e["time"]}{src}</td><td>{tag} {html.escape(e["note"])}</td>'
                         f'<td class="small muted">{html.escape(e["title"][:160])}</td></tr>')
            c.append("</table></details>")
        elif not evs:
            c.append('<p class="small muted">Ad-hoc ещё не собраны (дыра закрывается через Unternehmensregister).</p>')
        cards.append("".join(c))
    page = (f'<!doctype html><html lang="ru"><meta charset="utf-8"><title>Немецкие арендодатели — карточки</title>'
            f'<style>{CSS}</style><main><h1>Немецкие арендодатели: долг, аренда, события</h1>'
            f'<p class="muted small">Учебный разбор метода, не инвестрекомендация. Собрано {date.today():%d.%m.%Y} '
            f'из отчётов (база fundamentals.db) и ad-hoc EQS.</p>{TERMS}'
            '<table><tr><th>Компания</th><th></th><th>LTV по отчёту</th><th>на дату</th><th>Покрытие процентов</th>'
            '<th>год</th><th>Долговых событий</th><th>последнее</th></tr>' + "".join(summary) + "</table>"
            + "".join(cards) + "</main></html>")
    open(OUT, "w").write(page)
    print(OUT, len(cards), "карточек")


if __name__ == "__main__":
    main()
