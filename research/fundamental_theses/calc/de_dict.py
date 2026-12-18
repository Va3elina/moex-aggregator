"""Словарь показателей для немецких МСФО-отчётов: поле базы → понятия ESEF (по порядку приоритета).

Поля те же по смыслу, что в EXTRACT_BRIEF.md (Россия), плюс отраслевые для недвижимости.
Для периода (P&L, потоки) берём факт с start/end; для баланса — instant.
Знак: как в ESEF (расходы обычно положительные — так помечены в отчёте; см. sign в esef.py).
Список понятий = «сложить все найденные»: SUM; иначе первый найденный: FIRST.
"""

FIELDS = {
    # --- отчёт о прибылях и убытках (period)
    "rental_income": ("FIRST", ["ifrs-full:RentalIncomeFromInvestmentProperty", "ifrs-full:RentalIncome"]),
    "revenue_property_mgmt": ("FIRST", ["vna:RevenueFromPropertyManagement"]),
    "fair_value_change": ("FIRST", ["ifrs-full:GainsLossesOnFairValueAdjustmentInvestmentProperty"]),
    "da": ("FIRST", ["ifrs-full:DepreciationAmortisationAndImpairmentLossReversalOfImpairmentLossRecognisedInProfitOrLoss",
                     "ifrs-full:DepreciationAndAmortisationExpense"]),
    "interest_income": ("FIRST", ["ifrs-full:RevenueFromInterest", "ifrs-full:InterestIncome", "ifrs-full:FinanceIncome"]),
    "interest_expense": ("FIRST", ["ifrs-full:InterestExpense", "ifrs-full:FinanceCosts"]),
    "earnings_wo_tax": ("FIRST", ["ifrs-full:ProfitLossBeforeTax"]),
    "income_tax": ("FIRST", ["ifrs-full:IncomeTaxExpenseContinuingOperations"]),
    "earnings": ("FIRST", ["ifrs-full:ProfitLoss"]),
    # --- баланс (instant)
    "investment_property": ("FIRST", ["ifrs-full:InvestmentProperty"]),
    "total_assets": ("FIRST", ["ifrs-full:Assets"]),
    "current_assets": ("FIRST", ["ifrs-full:CurrentAssets"]),
    "equity": ("FIRST", ["ifrs-full:Equity"]),
    "equity_parent": ("FIRST", ["ifrs-full:EquityAttributableToOwnersOfParent"]),
    "total_liabilities": ("FIRST", ["ifrs-full:Liabilities"]),
    "current_liabilities": ("FIRST", ["ifrs-full:CurrentLiabilities"]),
    "cash_and_equiv": ("FIRST", ["ifrs-full:CashAndCashEquivalents"]),
    # «originäre finanzielle Verbindlichkeiten» = кредиты + облигации (без деривативов и аренды)
    "long_term_debt": ("FIRST", ["ifrs-full:OtherNoncurrentFinancialLiabilities", "ifrs-full:NoncurrentPortionOfNoncurrentBorrowings",
                                 "ifrs-full:LongtermBorrowings"]),
    "current_debt": ("FIRST", ["ifrs-full:OtherCurrentFinancialLiabilities", "ifrs-full:CurrentPortionOfNoncurrentBorrowings",
                               "ifrs-full:ShorttermBorrowings"]),
    "long_term_lease": ("FIRST", ["ifrs-full:NoncurrentLeaseLiabilities"]),
    "current_lease": ("FIRST", ["ifrs-full:CurrentLeaseLiabilities"]),
    "deferred_tax_liab": ("FIRST", ["ifrs-full:DeferredTaxLiabilities"]),
    "goodwill_intangibles": ("FIRST", ["ifrs-full:IntangibleAssetsAndGoodwill"]),
    # --- движение денег (period)
    "cfo": ("FIRST", ["ifrs-full:CashFlowsFromUsedInOperatingActivities"]),
    "cfi": ("FIRST", ["ifrs-full:CashFlowsFromUsedInInvestingActivities"]),
    "cff": ("FIRST", ["ifrs-full:CashFlowsFromUsedInFinancingActivities"]),
    "net_change_in_cash": ("FIRST", ["ifrs-full:IncreaseDecreaseInCashAndCashEquivalents"]),
    "capex_property": ("FIRST", ["ifrs-full:PurchaseOfInvestmentProperty"]),
    "capex_other": ("FIRST", ["ifrs-full:PurchaseOfOtherLongtermAssetsClassifiedAsInvestingActivities",
                              "ifrs-full:PurchaseOfPropertyPlantAndEquipmentClassifiedAsInvestingActivities"]),
    "acquisitions": ("FIRST", ["ifrs-full:CashFlowsUsedInObtainingControlOfSubsidiariesOrOtherBusinessesClassifiedAsInvestingActivities"]),
    "disposals_proceeds": ("FIRST", ["vna:ProceedsFromDisposalsOfInvestmentPropertiesAndAssetsHeldForSale"]),
    "cash_paid_for_interest": ("SUM", ["ifrs-full:InterestPaidClassifiedAsFinancingActivities",
                                       "ifrs-full:InterestPaidClassifiedAsOperatingActivities"]),
    "dividends_paid": ("FIRST", ["ifrs-full:DividendsPaidToEquityHoldersOfParentClassifiedAsFinancingActivities",
                                 "ifrs-full:DividendsPaidClassifiedAsFinancingActivities"]),
    "debt_raised": ("FIRST", ["ifrs-full:ProceedsFromBorrowingsClassifiedAsFinancingActivities"]),
    "debt_repaid": ("FIRST", ["ifrs-full:RepaymentsOfBorrowingsClassifiedAsFinancingActivities"]),
    "equity_raised": ("FIRST", ["ifrs-full:ProceedsFromIssuingShares"]),
}

INSTANT = {"investment_property", "total_assets", "current_assets", "equity", "equity_parent", "total_liabilities",
           "current_liabilities", "cash_and_equiv", "long_term_debt", "current_debt", "long_term_lease",
           "current_lease", "deferred_tax_liab", "goodwill_intangibles"}

# В PDF немецких отчётов расходы и оттоки напечатаны с минусом, в ESEF — положительными.
# База хранит как ESEF: расход/отток > 0. Значение из PDF для этих полей умножается на −1.
EXPENSE_FIELDS = {"da", "interest_expense", "income_tax", "capex_property", "capex_other", "acquisitions",
                  "cash_paid_for_interest", "dividends_paid", "debt_repaid"}


# ── Поправки по компаниям (ESEF): своё расширение словаря у каждой компании, префикс меняется по годам
#    (AT1:/at1:/abz_tn:), поэтому здесь ЛОКАЛЬНЫЕ имена (после «:»), сравнение без учёта регистра.
#    Применяются только к своей компании — для Vonovia no-op. Знак расширенных понятий — как в отчёте
#    (оттоки обычно отрицательные) → для EXPENSE_FIELDS берётся модуль (сверено с PDF при пилоте).
_DEBT_NC = ["NoncurrentPortionOfNoncurrentBondsIssued", "NoncurrentPortionOfNoncurrentLoansReceived",
            "NoncurrentPortionOfNoncurrentSecuredBankLoansReceived", "StraightAndConvertibleBonds",
            "StraightBonds", "ConvertibleBond"]
_DEBT_C = ["CurrentPortionOfLongtermBorrowings", "CurrentBondsIssuedAndCurrentPortionOfNoncurrentBondsIssued"]
_INT_PAID = ["InterestAndOtherFinancialExpensesPaidNet", "InterestOtherFinancialExpensesNet",
             "FinanceExpensesAndOtherFinancialResultsPaidNetClassifiedAsFinancingActivities"]
_CAPEX = ["AcquisitionsOfInvestmentPropertyAndInvesteesInvestmentInCapexAndAdvancesPaid",
          "AcquisitionsInvestmentPropertyInvesteesInvestmentCapexAdvancesPaid",
          "AcquisitionsInvestmentPropertyCapexAdvancesPaidNetClassifiedAsInvestingActivities",
          "AcquisitionsInvestmentPropertyCapexAdvancesPaidNet"]
_AROUNDTOWN_GROUP = {
    "rental_income": ("FIRST", ["Revenue"]),            # выручка = аренда + операционные платежи жильцов
    "interest_expense": ("FIRST", ["FinanceCosts", "InterestExpense"]),
    "long_term_debt": ("SUM", _DEBT_NC),
    "current_debt": ("SUM", _DEBT_C),
    "cash_paid_for_interest": ("FIRST", _INT_PAID),
    "capex_property": ("FIRST", _CAPEX),
}
# Adler: с 2020 (слияние с Consus) Revenue = аренда + продажи девелопмента и квартир (2020: 758,7 при аренде 383,9).
# Отдельного понятия аренды в ESEF Adler нет → rental_income берётся из PDF («Income from rental activities»).
# FinanceCosts Adler = проценты + переоценка опциона Consus/деривативов + обесценения + модификация облигаций
# (2020: 376,6 при процентах 174,4) → interest_expense тоже из PDF (облигации + кредиты из примечания).
# Кредиты Adler в ESEF размечены иначе: сумма понятий долга группы даёт только облигации (FY2025: 308 при 3 386).
_ADLER = {k: v for k, v in _AROUNDTOWN_GROUP.items()
          if k not in ("rental_income", "interest_expense", "long_term_debt", "current_debt")}
FIELDS_CO = {"AT1": _AROUNDTOWN_GROUP, "GYC": _AROUNDTOWN_GROUP, "ADJ": _ADLER}
