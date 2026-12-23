"""Карточка ретро-случая: что было видно в отчётности на каждую дату публикации и что стало с ценой.

Правила (после аудита 12.12.2026):
- показатель доступен со СЛЕДУЮЩЕГО торгового дня после даты пресс-релиза (pub), не даты PDF;
- цифры — как их публиковали ТОГДА: case["vintages"] = [{"until": дата, "values": {квартал: {метрика: число}}}]
  подменяет значения кварталов для строк с pub < until (пересчёты задним числом не подсматриваем);
- горизонты 3/6/12 мес — календарные (первый торговый день ≥ дата + N мес), в данных есть торги выходного дня;
- доходность с дивидендами: (P_конец + дивиденды с экс-датой в (старт, конец]) / P_старт − 1, без реинвеста;
- «где впервые видно» считается кодом по порогам case["thresholds"].
Запуск: python3 -I card.py case.json prices.csv > card.md
"""
import csv, json, sys, datetime as dt, bisect

FLOWS = ["revenue", "operating_income", "depr_depl_amort", "interest_expense", "earnings", "cfo", "capex"]


def add_months(d, m):
    y, mo = divmod(d.month - 1 + m, 12)
    import calendar
    return dt.date(d.year + y, mo + 1, min(d.day, calendar.monthrange(d.year + y, mo + 1)[1]))


class Px:
    def __init__(self, px, divs):
        self.px, self.days, self.divs = px, sorted(px), divs

    def on_or_after(self, d):
        i = bisect.bisect_left(self.days, d)
        return self.days[i] if i < len(self.days) else None

    def ret(self, a, b):
        if b is None or b < a:
            return None
        d = sum(x["amount"] for x in self.divs if a < dt.date.fromisoformat(x["ex"]) <= b)
        return (self.px[b] + d) / self.px[a] - 1


def quarters_as_of(case, pub):
    qs = [dict(q) for q in case["quarters"]]
    for v in case.get("vintages", []):
        if pub and pub < v["until"]:
            for q in qs:
                q.update(v["values"].get(q["q"], {}))
    return qs


def metrics(qs, i):
    w = qs[max(0, i - 3): i + 1]
    L = {k: (sum(q[k] for q in w) if len(w) == 4 and all(q.get(k) is not None for q in w) else None) for k in FLOWS}
    q = qs[i]
    ebitda = None if L["operating_income"] is None else L["operating_income"] + abs(L["depr_depl_amort"])
    debt = sum(q.get(k) or 0 for k in ("current_debt", "long_term_debt"))
    lease = sum(q.get(k) or 0 for k in ("current_lease", "long_term_lease"))
    nd = debt + lease - (q.get("cash_and_equiv") or 0)
    return {
        "nd_ebitda": nd / ebitda if ebitda and ebitda > 0 else None,
        "cov": ebitda / abs(L["interest_expense"]) if ebitda is not None and L["interest_expense"] else None,
        "st_share": (q.get("current_debt") or 0) / debt if debt else None,
        "fcf_ltm": None if L["cfo"] is None else L["cfo"] - abs(L["capex"]),
        "equity": q.get("equity"),
    }


def build(case, P):
    rows = []
    for i, q0 in enumerate(case["quarters"]):
        qs = quarters_as_of(case, q0.get("pub"))
        r = {"q": q0["q"], "pub": q0.get("pub"), **metrics(qs, i)}
        if r["pub"]:
            a = P.on_or_after(dt.date.fromisoformat(r["pub"]) + dt.timedelta(days=1))
            if a:
                r["avail"], r["px"] = a, P.px[a]
                for m in (3, 6, 12):
                    t = add_months(a, m)
                    r[f"ret_{m}"] = P.ret(a, P.on_or_after(t)) if t <= P.days[-1] else None
                r["ret_now"] = P.ret(a, P.days[-1])
        rows.append(r)
    return rows


TESTS = {
    "nd_ebitda_gt": lambda r, v: r["nd_ebitda"] is not None and r["nd_ebitda"] > v,
    "cov_le": lambda r, v: r["cov"] is not None and r["cov"] <= v,
    "fcf_lt": lambda r, v: r["fcf_ltm"] is not None and r["fcf_ltm"] < v,
    "equity_lt": lambda r, v: r["equity"] is not None and r["equity"] < v,
}


def first_hits(case, rows):
    out = []
    for th in case.get("thresholds", []):
        hit = next((r for r in rows if r.get("avail") and all(TESTS[k](r, v) for k, v in th["test"].items())), None)
        out.append((th["name"], hit))
    return out


def f(v, kind):
    if v is None:
        return "—"
    return {"x": f"{v:.2f}", "pct": f"{v*100:+.0f} %", "share": f"{v*100:.0f} %", "m": f"{v/1000:.1f}"}[kind]


def render(case, rows, P):
    o = [f"# {case['name']} — что было видно и когда", "", case.get("summary", ""), "",
         "| Квартал | Доступно с | Цена | ЧД/EBITDA | EBITDA/проценты | Доля короткого долга | FCF 12м, млрд | Капитал, млрд | 3м | 6м | 12м |",
         "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        o.append(f"| {r['q']} | {r.get('avail','—')} | {r.get('px','—')} | {f(r['nd_ebitda'],'x')} | {f(r['cov'],'x')} | "
                 f"{f(r['st_share'],'share')} | {f(r['fcf_ltm'],'m')} | {f(r['equity'],'m')} | "
                 f"{f(r.get('ret_3'),'pct')} | {f(r.get('ret_6'),'pct')} | {f(r.get('ret_12'),'pct')} |")
    o += ["", f"Доходность — с дивидендами, календарные месяцы. Последняя цена: {P.days[-1]} = {P.px[P.days[-1]]}.", "",
          "## Где впервые было видно (считается кодом)", "",
          "| Порог | Первый отчёт | Доступно с | Цена | Через 12 мес | До последней цены |", "|---|---|---|---|---|---|"]
    for name, r in first_hits(case, rows):
        o.append(f"| {name} | " + (f"{r['q']} | {r['avail']} | {r['px']} | {f(r.get('ret_12'),'pct')} | {f(r.get('ret_now'),'pct')} |"
                                    if r else "не сработал | — | — | — | — |"))
    o += ["", "## Оговорки", ""] + [f"- {x}" for x in case.get("caveats", [])]
    o += ["", "## События", ""] + [f"- {e['date']} — {e['what']} ({e.get('src','')})" for e in case.get("events", [])]
    return "\n".join(o)


if __name__ == "__main__":
    case = json.load(open(sys.argv[1]))
    px = {dt.date.fromisoformat(d): float(c) for d, c in csv.reader(open(sys.argv[2]))}
    P = Px(px, case.get("dividends", []))
    print(render(case, build(case, P), P))
