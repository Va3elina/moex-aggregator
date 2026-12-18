# Инструкция чтецу: отчёт промышленной компании (автопром, поставщики, машиностроение) → адреса

**Чисел не пишешь, только адреса** ячеек (`p<стр>.l<строка>.c<n>`). Число по адресу берёт код — опечаток и
«вспомненных» цифр быть не может. Отчёты немецкие и английские (МСФО, Konzernabschluss / Zwischenbericht).

## Столбцы: `cur` и `prev`
- `cur` — период отчёта: ОПУ и потоки — с начала года до конца периода (9M2019 = 01.01–30.09.2019); баланс — на конец периода.
- `prev` — сравнение: ОПУ и потоки — тот же период прошлого года; баланс — **31.12 прошлого года**.
- Если рядом есть отдельный квартал (Q3, «3. Quartal», «Q2») и накопленный (9M, «Januar–Juni», H1) — бери **накопленный**.
- Порядок столбцов бывает «прошлый, текущий» — смотри `[шапку]` ячеек и шапку в тексте. Столбец «Anhang/Note»
  сдвигает номера `c` — адрес должен указывать на число нужного года.
- В отчёте автоконцерна бывает несколько ОПУ/балансов/потоков: **группа (Konzern)** и разрезы по направлениям
  (Automobile / Automotive, Financial Services, Motorcycles). В `lines` — **только группа**. Разрезы — в `company` (ниже).

## Словарь `lines` (группа)
ОПУ (Gewinn- und Verlustrechnung / Income statement):
- `revenue` — Umsatzerlöse / Revenues; `cost_of_sales` — Umsatzkosten / Cost of sales; `gross_profit` — Bruttoergebnis
- `rnd_expense` — Forschungs- und Entwicklungskosten, если это строка ОПУ (ОПУ по функциям у BMW); нет строки — пусто
- `ebit` — Operatives Ergebnis / EBIT / Profit before financial result / Operating result (строка ОПУ группы)
- `da` — Abschreibungen, если это строка ОПУ (ОПУ по видам расходов); иначе пусто
- `finance_income` / `finance_costs` — Finanzerträge / Finanzaufwendungen (или Zinserträge / Zinsaufwendungen, если
  только они); только нетто-строка «Finanzergebnis» → оба пусто, нетто с адресом в notes
- `earnings_wo_tax` — Ergebnis vor Steuern; `income_tax` — Ertragsteuern
- `earnings` — Ergebnis nach Steuern / Net income (до деления на доли); `earnings_parent` — доля акционеров материнской
  (у VW «Aktionäre der Volkswagen AG» + «Hybridkapitalgeber» — списком двух адресов)

Баланс (Bilanz / Balance sheet):
- `total_assets` — Summe Aktiva / Bilanzsumme; `current_assets` — kurzfristige Vermögenswerte
- `inventories` — Vorräte; `trade_receivables` — Forderungen aus Lieferungen und Leistungen
- `cash_and_equiv` — Zahlungsmittel und Zahlungsmitteläquivalente; `current_securities` — Wertpapiere (kurzfristig)
- `equity` — Summe Eigenkapital (вкл. Minderheiten и гибридный капитал); `equity_parent` — доля акционеров материнской
  **вместе с гибридным капиталом** (у VW «Aktionäre der Volkswagen AG» + «Hybridkapitalgeber» — список двух адресов)
- `total_liabilities` — итог обязательств, если строка есть (нет → пусто, код сложит долго- и краткосрочные)
- `current_liabilities` — kurzfristige Schulden / Verbindlichkeiten
- `long_term_debt` / `current_debt` — Finanzschulden / Finanzverbindlichkeiten / Financial liabilities
  (lang-/kurzfristig). Облигации, кредиты, ABS — всё это долг. У автоконцернов сюда входит долг банка (Financial
  Services) — это нормально, бери строку группы как есть.
- `trade_payables` — Verbindlichkeiten aus Lieferungen und Leistungen; `pensions` — Rückstellungen für Pensionen
- `goodwill_intangibles` — Immaterielle Vermögenswerte **включая Goodwill**: если Goodwill и прочие нематериальные
  активы — две строки, список из двух адресов; `ppe` — Sachanlagen (без «Vermietete Vermögenswerte» —
  сданных в лизинг машин)

Потоки (Kapitalflussrechnung / Cash flow statement):
- `cfo` / `cfi` / `cff` — Cashflow aus laufender Geschäftstätigkeit / Investitionstätigkeit / Finanzierungstätigkeit
- `fx_effect` — всё, что стоит между потоками и итогом: Wechselkursbedingte Änderungen + изменение состава группы
  (Konsolidierungskreis) + резерв под убытки по деньгам — списком адресов; `net_change_in_cash` — строка как напечатана (бывает до курсовой
  разницы, бывает после — код проверит оба варианта; в notes — какая); `net_change_in_cash` — Veränderung der Zahlungsmittel (итог)
- `capex` — Investitionen in Sachanlagen и immaterielle Vermögenswerte (две строки → списком; у VW одна строка
  «… Sachanlagen und als Finanzinvestition gehaltene Immobilien»). Без лизинговых машин и без инвестиций в компании.
- `capitalized_dev` — Zugänge aktivierter Entwicklungskosten / Capitalised development costs, если строка есть отдельно
- `acquisitions` — Erwerb von Tochterunternehmen / Beteiligungen (покупка контроля)
- `dividends_paid` — gezahlte Dividenden (акционерам; общая строка с долями меньшинства — берём её, в notes)
- `interest_paid` — gezahlte Zinsen (если строка есть в потоках); `lease_payments` — Tilgung von Leasingverbindlichkeiten

## Блок `company` (ключевые цифры: «Kennzahlen», «Key figures», отчёт руководства) — адрес + label
- `units` — продажи / поставки машин за период в штуках («Auslieferungen», «Deliveries», «Absatz», «Fahrzeugverkauf»).
  У поставщиков нет — пусто. В label — что именно (поставки клиентам / продажи / производство) и единицы (тыс. шт.).
- `employees` — сотрудники на конец периода.
- `ind_net_cash` — чистая ликвидность / чистый долг **промышленного бизнеса** (VW: «Nettoliquidität Konzernbereich
  Automobile»; BMW: «Net financial assets Automotive»; у поставщиков без банка — «Net financial debt / Netto-
  Finanzschulden» группы). В label — как называется и знак (ликвидность это или долг).
- `ind_fcf` — свободный денежный поток так, как его определяет компания (VW: «Netto-Cashflow Automobile»; BMW:
  «Free cash flow Automotive segment»; Continental: «Free cash flow»). В label — название.
- `adj_ebit` — скорректированный операционный результат («Operatives Ergebnis vor Sondereinflüssen», «adjusted EBIT»,
  «EBIT before special items»). Нет — пусто.
- `ebit_margin` — рентабельность, которую компания выносит в заголовок (%), в label — какая (EBIT-Marge Automotive,
  adjusted EBIT margin, Umsatzrendite).
- `order_intake` — Auftragseingang / order intake (у поставщиков и машиностроения).
- `rnd_total` — расходы на исследования и разработки всего («Forschungs- und Entwicklungskosten gesamt»,
  «Research and development expenditure»).
- `ind_revenue` / `ind_ebit` — выручка и операционный результат промышленного направления (VW Automobile, BMW
  Automotive), если отчёт их печатает.

## Ловушки
- Знак — как напечатано, код сам приведёт расходы к одному знаку. Не меняй знак и не бери модуль.
- Единицы: «Mio. €», «€ million», «T€», «Mrd. €» — смотри масштаб страницы; поставки в «Tsd. Fahrzeuge».
- Сноска, склеенная с числом («133,51)»), — не брать такую ячейку, в notes.
- Пересчитанный прошлый год («angepasst», «restated», «adjusted prior-year figures») — бери как напечатано, в notes.
- Неаудированный промежуточный отчёт — норма. `audit_flag` — только отказ аудитора от мнения, оговорка,
  «going concern» / «wesentliche Unsicherheit … Fortführung» (текст и страница).

## Типовые случаи — правило, а не сомнение (в `unsure` не ставить, пояснить в notes)
- Нет строки `gross_profit` / `rnd_expense` / `da` в ОПУ по видам/функциям — пусто, это нормально.
- Долг одной строкой без деления по срокам — всё в `long_term_debt`, `current_debt` пусто.
- `cfo` в квартальных отчётах VW/BMW бывает только у разрезов — если группы нет на страницах, пусто + notes.
`unsure` — только если на странице ДВА разных числа-кандидата и правило не решает, либо не уверен в столбце или единицах.

## Самопроверка (числа из ячеек, в notes)
Summe Aktiva = Summe Passiva; cfo + cfi + cff + fx_effect ≈ net_change_in_cash; revenue − cost_of_sales = gross_profit.
