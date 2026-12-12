"""Автопроверки одного отчёта и ряда отчётов. Возвращают список (код, отклонение %, текст)."""
from __future__ import annotations

TOL = 0.01  # 1 % — допуск на округления и мелкие статьи


def _rel(a, b):
    base = max(abs(a), abs(b), 1e-9)
    return abs(a - b) / base


def check_report(d):
    out = []
    def chk(code, a, b, text, tol=TOL):
        if a is None or b is None:
            out.append((code, None, "нет данных"))
            return
        r = _rel(a, b)
        out.append((code, r, "ok" if r <= tol else text))
    A, L, E = d.get("total_assets"), d.get("total_liabilities"), d.get("equity")
    chk("balance", A, None if L is None or E is None else L + E, "активы ≠ обязательства + капитал")
    ca, la = d.get("current_assets"), d.get("long_term_assets")
    chk("assets_split", A, None if ca is None or la is None else ca + la, "активы ≠ оборотные + внеоборотные")
    cl, ll = d.get("current_liabilities"), d.get("long_term_liabilities")
    chk("liab_split", L, None if cl is None or ll is None else cl + ll, "обязательства ≠ кратко + долгосрочные")
    cfo, cfi, cff, nc = (d.get(k) for k in ("cfo", "cfi", "cff", "net_change_in_cash"))
    fx = d.get("fx_effect_on_cash") or 0
    s = None if None in (cfo, cfi, cff) else cfo + cfi + cff
    # «чистое изменение денег» компании печатают и до, и после курсовой разницы — принимаем оба варианта
    if s is not None and nc is not None:
        scale = max(abs(cfo), abs(cfi), abs(cff), abs(nc), 1e-9)
        r = min(abs(s - nc), abs(s + fx - nc)) / scale
        out.append(("cf_sum", r, "ok" if r <= 0.01 else "CFO+CFI+CFF (+курс) ≠ изменение денег"))
    else:
        out.append(("cf_sum", None, "нет данных"))
    return out


def check_series(rows):
    """rows: список (period_end, dict) по возрастанию. Проверки между соседними периодами."""
    out = []
    for (p0, d0), (p1, d1) in zip(rows, rows[1:]):
        c0, c1, nc = d0.get("cash_and_equiv"), d1.get("cash_and_equiv"), d1.get("net_change_in_cash")
        if None not in (c0, c1, nc):
            scale = max(abs(c0), abs(c1), abs(nc), 1e-9)
            r = abs((c1 - c0) - nc) / scale
            out.append((p1, "cash_roll", r, "ok" if r <= 0.05 else "остаток денег не сходится с прошлым периодом"))
        for k in ("revenue", "total_assets"):
            a, b = d0.get(k), d1.get(k)
            if a and b and a > 0 and b > 0:
                ratio = b / a
                if ratio > 30 or ratio < 1 / 30:
                    out.append((p1, "units_" + k, ratio, "скачок ×%.0f — похоже на смену единиц" % ratio))
    return out
