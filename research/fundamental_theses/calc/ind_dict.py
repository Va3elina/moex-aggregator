"""Словарь показателей промышленной компании (автопром, машиностроение): поле базы → понятия ESEF.

Отдельно от de_dict.py (недвижимость), чтобы правки здесь не трогали рабочий конвейер недвижимости.
Режимы как в de_dict: FIRST — первое найденное понятие, SUM — сумма найденных.
Знак в базе как в ESEF: расход и отток > 0 (EXPENSE_FIELDS из PDF берутся по модулю).
"""

FIELDS = {
    # --- отчёт о прибылях и убытках (period)
    "revenue": ("FIRST", ["ifrs-full:Revenue"]),
    "cost_of_sales": ("FIRST", ["ifrs-full:CostOfSales"]),
    "gross_profit": ("FIRST", ["ifrs-full:GrossProfit"]),
    "rnd_expense": ("FIRST", ["ifrs-full:ResearchAndDevelopmentExpense"]),
    "ebit": ("FIRST", ["ifrs-full:ProfitLossFromOperatingActivities"]),
    "da": ("FIRST", ["ifrs-full:DepreciationAmortisationAndImpairmentLossReversalOfImpairmentLossRecognisedInProfitOrLoss",
                     "ifrs-full:DepreciationAndAmortisationExpense"]),
    "finance_income": ("FIRST", ["ifrs-full:FinanceIncome"]),
    "finance_costs": ("FIRST", ["ifrs-full:FinanceCosts"]),
    "earnings_wo_tax": ("FIRST", ["ifrs-full:ProfitLossBeforeTax"]),
    "income_tax": ("FIRST", ["ifrs-full:IncomeTaxExpenseContinuingOperations"]),
    "earnings": ("FIRST", ["ifrs-full:ProfitLoss"]),
    "earnings_parent": ("FIRST", ["ifrs-full:ProfitLossAttributableToOwnersOfParent"]),
    # --- баланс (instant)
    "total_assets": ("FIRST", ["ifrs-full:Assets"]),
    "current_assets": ("FIRST", ["ifrs-full:CurrentAssets"]),
    "inventories": ("FIRST", ["ifrs-full:Inventories"]),
    "trade_receivables": ("FIRST", ["ifrs-full:CurrentTradeReceivables", "ifrs-full:TradeAndOtherCurrentReceivables"]),
    "cash_and_equiv": ("FIRST", ["ifrs-full:CashAndCashEquivalents"]),
    "current_securities": ("FIRST", ["ifrs-full:CurrentInvestments", "ifrs-full:OtherCurrentFinancialAssets"]),
    "equity": ("FIRST", ["ifrs-full:Equity"]),
    "equity_parent": ("FIRST", ["ifrs-full:EquityAttributableToOwnersOfParent"]),
    "total_liabilities": ("FIRST", ["ifrs-full:Liabilities"]),
    "current_liabilities": ("FIRST", ["ifrs-full:CurrentLiabilities"]),
    "long_term_debt": ("FIRST", ["ifrs-full:NoncurrentPortionOfNoncurrentBorrowings", "ifrs-full:LongtermBorrowings",
                                 "ifrs-full:NoncurrentFinancialLiabilities"]),
    "current_debt": ("FIRST", ["ifrs-full:CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings",
                               "ifrs-full:ShorttermBorrowings", "ifrs-full:CurrentFinancialLiabilities"]),
    "trade_payables": ("FIRST", ["ifrs-full:TradeAndOtherPayablesToTradeSuppliers", "ifrs-full:CurrentTradePayables",
                                 "ifrs-full:TradeAndOtherCurrentPayablesToTradeSuppliers"]),
    "pensions": ("FIRST", ["ifrs-full:NoncurrentRecognisedLiabilitiesDefinedBenefitPlan",
                           "ifrs-full:PostemploymentBenefitObligations"]),
    "goodwill_intangibles": ("FIRST", ["ifrs-full:IntangibleAssetsAndGoodwill", "ifrs-full:IntangibleAssetsOtherThanGoodwill"]),
    "ppe": ("FIRST", ["ifrs-full:PropertyPlantAndEquipment"]),
    # --- движение денег (period)
    "cfo": ("FIRST", ["ifrs-full:CashFlowsFromUsedInOperatingActivities"]),
    "cfi": ("FIRST", ["ifrs-full:CashFlowsFromUsedInInvestingActivities"]),
    "cff": ("FIRST", ["ifrs-full:CashFlowsFromUsedInFinancingActivities"]),
    "fx_effect": ("FIRST", ["ifrs-full:EffectOfExchangeRateChangesOnCashAndCashEquivalents"]),
    "net_change_in_cash": ("FIRST", ["ifrs-full:IncreaseDecreaseInCashAndCashEquivalents"]),
    "capex": ("SUM", ["ifrs-full:PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities",
                      "ifrs-full:PurchaseOfIntangibleAssetsClassifiedAsInvestingActivities"]),
    "capitalized_dev": ("FIRST", []),
    "acquisitions": ("FIRST", ["ifrs-full:CashFlowsUsedInObtainingControlOfSubsidiariesOrOtherBusinessesClassifiedAsInvestingActivities"]),
    "dividends_paid": ("FIRST", ["ifrs-full:DividendsPaidClassifiedAsFinancingActivities"]),
    "interest_paid": ("SUM", ["ifrs-full:InterestPaidClassifiedAsFinancingActivities",
                              "ifrs-full:InterestPaidClassifiedAsOperatingActivities"]),
    "lease_payments": ("FIRST", ["ifrs-full:PaymentsOfLeaseLiabilitiesClassifiedAsFinancingActivities"]),
}

INSTANT = {"total_assets", "current_assets", "inventories", "trade_receivables", "cash_and_equiv", "current_securities",
           "equity", "equity_parent", "total_liabilities", "current_liabilities", "long_term_debt", "current_debt",
           "trade_payables", "pensions", "goodwill_intangibles", "ppe"}

EXPENSE_FIELDS = {"cost_of_sales", "rnd_expense", "da", "finance_costs", "capex", "capitalized_dev", "acquisitions",
                  "dividends_paid", "interest_paid", "lease_payments"}  # income_tax — особый случай (бывает доходом)

LINE_FIELDS = list(FIELDS)

# Показатели компании (таблица ключевых цифр, отчёт руководства) — как напечатано, единицы в label.
CO_FIELDS = ["units", "employees", "ind_net_cash", "ind_fcf", "adj_ebit", "ebit_margin", "order_intake", "rnd_total",
             "ind_revenue", "ind_ebit"]
CO_INSTANT = {"ind_net_cash", "employees"}
CO_MONEY = {"ind_net_cash", "ind_fcf", "adj_ebit", "order_intake", "rnd_total", "ind_revenue", "ind_ebit"}  # → млн по масштабу

# Расширения ESEF по компаниям — ЛОКАЛЬНЫЕ имена (после «:»), без учёта регистра.
_VW = {
    "earnings_parent": ("SUM", ["ErgebnisnachSteuernentfaelltaufAktionaerederVolkswagenAG",
                                "ErgebnisnachSteuernentfaelltaufHybridkapitalgeberderVolkswagenAG"]),
    "long_term_debt": ("FIRST", ["LangfristigeFinanzschulden"]),
    "current_debt": ("FIRST", ["KurzfristigeFinanzschulden"]),
    "ppe": ("FIRST", ["SachanlagenohnevermieteteVermoegenswerte"]),
    "capex": ("FIRST", ["InvestitioneninImmaterielleVermoegenswerteohneaktivierteEntwicklungskostenSachanlagenundAlsFinanzinvestitiongehalteneImmobilien"]),
    "capitalized_dev": ("FIRST", ["ZugaengeaktivierterEntwicklungskosten"]),
}
FIELDS_CO = {"VOW3": _VW}
