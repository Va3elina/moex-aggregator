"""Формулы показателей — единственное место, где они определены.

Модель (или агрегатор) только достаёт исходные строки отчёта; всё производное
считается здесь. Каждая формула — явная, с правилом на пропуски: если нет
нужной строки, результат None, а не ноль.
"""
from __future__ import annotations

# Исходные строки, которые извлекаем из отчёта (единый словарь для FM, PDF, ESEF).
RAW_LINES = [
    "revenue", "cost_of_sales", "operating_income", "depr_depl_amort",
    "interest_expense", "interest_income", "earnings_wo_tax", "earnings",
    "total_assets", "current_assets", "long_term_assets",
    "total_liabilities", "current_liabilities", "long_term_liabilities",
    "equity", "cash_and_equiv", "short_term_investments",
    "current_debt", "long_term_debt", "current_lease", "long_term_lease",
    "accounts_receivable", "inventories", "accounts_payable",
    "cfo", "cfi", "cff", "net_change_in_cash", "capex",
    "cash_paid_for_interest", "payments_for_dividends",
]


def _g(d, *keys):
    vals = [d.get(k) for k in keys]
    return None if any(v is None for v in vals) else vals


def ebitda(d):
    """EBITDA = операционная прибыль + амортизация (не «скорректированная» компании)."""
    v = _g(d, "operating_income", "depr_depl_amort")
    return None if v is None else v[0] + abs(v[1])


def gross_debt(d, with_lease=True):
    """Долг = краткосрочный + долгосрочный (+ аренда по МСФО 16)."""
    v = _g(d, "current_debt", "long_term_debt")
    if v is None:
        return None
    s = v[0] + v[1]
    if with_lease:
        s += (d.get("current_lease") or 0) + (d.get("long_term_lease") or 0)
    return s


def net_debt(d, with_lease=True):
    """Чистый долг = долг − деньги (краткосрочные вложения НЕ вычитаем: часто это не деньги)."""
    gd, cash = gross_debt(d, with_lease), d.get("cash_and_equiv")
    return None if gd is None or cash is None else gd - cash


def fcf(d):
    """Свободный денежный поток = операционный поток − капзатраты (капзатраты по модулю)."""
    v = _g(d, "cfo", "capex")
    return None if v is None else v[0] - abs(v[1])


def interest_coverage(d):
    """Покрытие процентов = EBIT / процентные расходы. EBIT = операционная прибыль."""
    v = _g(d, "operating_income", "interest_expense")
    if v is None or v[1] == 0:
        return None
    return v[0] / abs(v[1])


def cash_interest_coverage(d):
    """Покрытие процентов деньгами = (CFO + уплаченные проценты) / уплаченные проценты."""
    v = _g(d, "cfo", "cash_paid_for_interest")
    if v is None or v[1] == 0:
        return None
    return (v[0] + abs(v[1])) / abs(v[1])


def net_debt_to_ebitda(d):
    nd, e = net_debt(d), ebitda(d)
    return None if nd is None or not e else nd / e


def short_debt_share(d):
    """Доля долга к погашению в ближайшие 12 мес (стена рефинансирования)."""
    gd = gross_debt(d, with_lease=False)
    cd = d.get("current_debt")
    return None if not gd or cd is None else cd / gd


def accruals_ratio(d):
    """Доля начислений = (чистая прибыль − CFO) / активы. Высокая → прибыль без денег."""
    v = _g(d, "earnings", "cfo", "total_assets")
    return None if v is None or not v[2] else (v[0] - v[1]) / v[2]


DERIVED = {
    "ebitda": ebitda, "net_debt": net_debt, "fcf": fcf,
    "interest_coverage": interest_coverage, "cash_interest_coverage": cash_interest_coverage,
    "net_debt_to_ebitda": net_debt_to_ebitda, "short_debt_share": short_debt_share,
    "accruals_ratio": accruals_ratio,
}
