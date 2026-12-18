# Инструкция чтецу: немецкий МСФО-отчёт (Konzernabschluss / Zwischenbericht) → адреса

Работа та же, что в `EXTRACT_BRIEF.md` (прочитай его разделы «Что тебе дают», «Несколько строк», «Ловушки»,
«Самопроверка»): **чисел не пишешь, только адреса** из `layout.json`. Отличия — ниже.

## Что дают
Папка документа: `layout.json`, `text.txt`, `meta.json` (компания, период вида FY2018 / H12016 / Q12015 / 9M2019).
Числа в немецком формате уже переведены (`raw` «1.559,0» → `value` 1559.0). Минус бывает тире «–».

## Столбцы: `cur` и `prev` вместо годов
- `cur` — период самого отчёта: для ОПУ и потоков — с начала года до конца периода (9M2019 = 01.01–30.09.2019);
  для баланса — на конец периода.
- `prev` — столбец сравнения: ОПУ и потоки — тот же период прошлого года; баланс — **31.12 прошлого года**
  (так в промежуточных отчётах), для годового — 31.12 прошлого года.
- Квартальные отчёты иногда дают **отдельно квартал** (Q3 = 01.07–30.09) рядом с 9M. Бери только накопленный с
  начала года столбец; квартальный — нет.
- Порядок столбцов бывает «прошлый, текущий» — смотри `header` и шапку в `text.txt`.

## Словарь (имена полей как в базе; ESEF-понятие для справки)
ОПУ (Konzern-Gewinn- und Verlustrechnung):
- `rental_income` — Mieteinnahmen (RentalIncomeFromInvestmentProperty)
- `revenue_property_mgmt` — Umsatzerlöse aus der Bewirtschaftung, если строка есть
- `fair_value_change` — Ergebnis aus der Bewertung von Investment Properties (переоценка недвижимости)
- `da` — Abschreibungen und Wertminderungen (строка ОПУ)
- `interest_income` — Zinserträge; `interest_expense` — Zinsaufwand (строка ОПУ; знак как напечатан)
- `earnings_wo_tax` — Ergebnis vor Steuern (EBT); `income_tax` — Ertragsteuern
- `earnings` — Periodenergebnis (итог, до деления на акционеров и неконтрольные доли)

Баланс (Konzernbilanz):
- `investment_property` — Investment Properties; `total_assets` — Summe Aktiva; `current_assets` — kurzfristige Vermögenswerte
- `equity` — Summe Eigenkapital (вкл. Anteile anderer Gesellschafter); `equity_parent` — Eigenkapital der Anteilseigner
- `total_liabilities` — Summe Schulden/Verbindlichkeiten, если строка есть (нет → `not_found`, код сложит)
- `current_liabilities` — kurzfristige Schulden
- `cash_and_equiv` — Zahlungsmittel und Zahlungsmitteläquivalente (строка баланса)
- `long_term_debt` / `current_debt` — originäre finanzielle Verbindlichkeiten (langfristig / kurzfristig). В старых
  отчётах может называться «Finanzverbindlichkeiten» / «Verbindlichkeiten gegenüber Kreditinstituten» + «Anleihen» —
  тогда список адресов. Без деривативов и аренды.
- `long_term_lease` / `current_lease` — Verbindlichkeiten aus Leasing (с 2019, IFRS 16)
- `deferred_tax_liab` — passive latente Steuern; `goodwill_intangibles` — immaterielle Vermögenswerte (вкл. Goodwill)

Потоки (Kapitalflussrechnung):
- `cfo` / `cfi` / `cff` — Cashflow aus der betrieblichen / Investitions- / Finanzierungstätigkeit
- `net_change_in_cash` — Nettoveränderung der Zahlungsmittel
- `capex_property` — Auszahlungen für Investitionen in Investment Properties
- `capex_other` — Auszahlungen für Investitionen in Sachanlagen und immaterielle Vermögenswerte (список, если несколько)
- `acquisitions` — Auszahlungen für den Erwerb von Anteilen an Unternehmen / Tochterunternehmen
- `disposals_proceeds` — Einzahlungen aus dem Verkauf von Investment Properties (и zur Veräußerung gehaltener)
- `cash_paid_for_interest` — gezahlte Zinsen; `dividends_paid` — Dividendenzahlung an Aktionäre der Vonovia/Gesellschaft
- `debt_raised` / `debt_repaid` — Einzahlungen aus der Aufnahme / Auszahlungen für die Tilgung von Finanzverbindlichkeiten
- `equity_raised` — Einzahlungen aus Kapitalerhöhung

Показатели компании (таблица «Ausgewählte Kennzahlen» / «Kennzahlen» в начале отчёта) → блок `company`:
`ffo` (FFO 1 / Group FFO; с 2024 не публикуется), `adj_ebt` (Adjusted EBT, с 2024), `adj_ebitda` (Adjusted EBITDA Total / bereinigtes EBITDA), `ltv` (LTV, %),
`nta_per_share` (EPRA NTA / NAV je Aktie), `fair_value_portfolio` (Verkehrswert des Immobilienbestands), `units`
(собственные квартиры — «eigene Wohnungen»; все управляемые — в `label`), `vacancy` (Leerstandsquote, %). Брать `cur`; название показателя в отчёте —
в `notes` (компания меняла определения: FFO 1 → Group FFO в 2022, EPRA NAV → NTA в 2020).

## Ответ
```json
{"document": "...", "period": "9M2019",
 "lines":   {"rental_income": {"cur": "p20.l9.c2", "prev": "p20.l9.c1"}},
 "company": {"ffo": {"cur": "p2.l14.c1", "label": "FFO 1"}},
 "not_found": {"revenue_property_mgmt": "строки нет до 2023"},
 "notes": [], "ok": true}
```
Самопроверка: Summe Aktiva = Summe Passiva; деньги начало + изменение (+ курс) = деньги конец; cfo+cfi+cff = изменение.

## Уточнения после пилота (13.12.2026)
- Знак — как напечатано; код сам приведёт расходы к одному знаку. Не меняй знак и не бери модуль.
- Старые отчёты: только «Finanzerträge / Finanzaufwendungen» → бери их как `interest_income` / `interest_expense`, в `notes`.
- `dividends_paid`: если строка общая (акционеры + неконтрольные доли) — бери её, в `notes`.
- `net_change_in_cash`: итог «gesamt» (вся группа), не только продолжающаяся деятельность.
- Столбец «Anhang/Ziffer» сдвигает номера `c` — проверяй, что адрес указывает на число нужного года (`header`).

## Режим M: график погашений долга (только годовые отчёты)
Таблица в Konzernanhang (примечаниях): «Fälligkeiten und Durchschnittszinssätze der Nominalverpflichtungen» /
«Die Tilgung der Nominalverpflichtungen verteilt sich wie folgt» (в 2025 — p275). Бывает в старых отчётах под именем
«Restlaufzeiten» / «Fälligkeitsstruktur» / «Finanzverbindlichkeiten nach Laufzeiten». Рядом — та же таблица за
прошлый год («Im Vorjahr…») — бери только ТЕКУЩИЙ год отчёта.
Ответ `answer_M.json`:
```json
{"document": "...", "period": "FY2025", "page": 275,
 "rows": [{"label": "Unternehmensanleihe (EMTN)", "nominal": "p275.l20.c1", "end_year": "p275.l20.c2",
           "coupon": "p275.l20.c3", "buckets": {"2026": "p275.l20.c4", "2027": "...", "ab 2031": "..."}}],
 "total": {"nominal": "...", "buckets": {"2026": "...", "...": "..."}},
 "bucket_years": ["2026","2027","2028","2029","2030","ab 2031"],
 "notes": [], "ok": true}
```
Пустая ячейка корзины — просто не указывай год. Самопроверка: сумма корзин строки = номинал; сумма строк = итог
(расхождение ≤ 0,2). Нет такой таблицы — найди ближайшую по смыслу (сроки финансовых обязательств, Liquiditätsrisiko:
undiskontierte Tilgungen/Zinsen по годам) и опиши в notes; нет ничего — `ok: false`.

## Отчёты на английском (Aroundtown, Grand City, Adler — Люксембург)
Те же поля, английские названия строк:
- rental_income — «Rental and operating income» / «Revenue» (у группы Aroundtown выручка = аренда + операционные платежи);
  отдельная «Net rental income» — НЕ rental_income (у одних вычтены расходы, у Adler это аренда без коммуналки) → co_rental_pure.
- fair_value_change — «Property revaluations and capital gains» / «Change in fair value of investment properties».
- interest_expense — «Finance expenses» / «Interest expenses»; «Other financial results» — НЕ сюда.
- cash_paid_for_interest — «Interest and other financial expenses paid, net» / «Interest paid».
- long_term_debt — сумма: «Loans and borrowings» (non-current) + «Straight bonds» + «Convertible bonds»
  (+ «Bonds» non-current) — списком адресов; current_debt — «Current portion of long-term loans» + текущая часть
  облигаций («Straight bonds - current»).
- capex_property — «Acquisitions of investment property, investment in capex and advances paid».
- **Бессрочные гибридные облигации** («Perpetual notes», «Equity attributable to perpetual notes investors») стоят
  ВНУТРИ капитала — не включай их в долг; отдельно в блок company: `co_perpetual_notes` (адрес). Это важно: по смыслу
  это почти долг с купоном, но по МСФО капитал.
- Блок company у этих компаний: `co_ltv` (LTV), `co_ffo1` (FFO I), `co_epra_ntA` / `co_epra_nrv` (EPRA NTA/NRV на акцию),
  `co_icr` (ICR), `co_unencumbered` (Unencumbered assets ratio, %), `co_rating` (текст рейтинга S&P, если в отчёте),
  `co_units` (число квартир/юнитов), `co_vacancy` (EPRA vacancy).

## Уточнения после второго пилота (6 компаний, 13.12.2026)
- Порядок столбцов бывает «квартал, потом с начала года» (LEG H1: Q2 24, Q2 23, H1 24, H1 23) — бери накопленный.
- Конвертируемые облигации (Wandelanleihen / convertible bonds) и обычные облигации — часть долга, списком с банками.
- `cfo` — «Cashflow aus betrieblicher Geschäftstätigkeit» (после процентов и налогов), а не «Operativer Cashflow».
- `current_assets` / `current_liabilities` — именованная строка как есть; в notes — входит ли в неё held for sale.
- `rental_income`: только доход от аренды (аренда + операционные платежи жильцов, как Revenue у Aroundtown).
  Если «Revenue» включает продажи квартир/девелопмент/услуги — Revenue НЕ брать: бери строку аренды
  («Income from rental activities», «Erlöse aus Vermietung»), а чистую аренду (Nettokaltmiete / «Net rental income»
  у Adler — это аренда без коммуналки, а не за вычетом расходов) — в company.co_rental_pure. (14.12.2026: Adler 2020
  Revenue 758,7 при аренде 383,9 — долг/аренда занижен вдвое.) Адрес должен указывать на ту строку, которую ты
  называешь в notes.
- `da` нет в ОПУ (ОПУ по функциям) → `not_found`, адрес из ОДДС — в company.co_da_cf.
- Finance costs явно не проценты (обесценения, переоценка инвестиций) → в notes, адрес «чистых» процентов из ОДДС/примечаний, если есть.
- Аудитор отказался выразить мнение / оговорка → company.co_audit_flag (текст, страница).
- Сноска, склеенная с числом («133,51)» = 133,5 + сноска 1), → не брать такую ячейку, в notes.
- EPRA NAV до 2020 → co_epra_nrv с label «EPRA NAV»; NTA ещё не публиковался.

## Типовые случаи — это правило, а не сомнение (14.12.2026, после ночного прогона 14 компаний)
Ниже случаи, на которых модели чаще всего ставили `unsure`, хотя ответ однозначен. Следуй правилу, поясни в notes,
в `unsure` НЕ ставь.
- **Доли коммандитистов в обязательствах** (Deutsche EuroShop: «Abfindungsansprüche von Kommanditisten»; Demire:
  minority interests reported as liabilities). По МСФО (IAS 32) это обязательство. `equity` = «Summe Eigenkapital»
  из баланса, без этих долей; `total_liabilities` — сумма всех строк пассива ниже капитала, если строки «итого
  обязательства» нет — пусто. Цифра капитала «inkl. Fremdanteile» из обзорной таблицы — не `equity`.
- **Долг без деления по срокам** («Verbindlichkeiten gegenüber Kreditinstituten» одной строкой, старые HGB-отчёты):
  всё в `long_term_debt`, `current_debt` пусто, в notes «без деления по срокам».
- **Облигации, банковские кредиты, Schuldscheindarlehen, займы акционера в одной строке** «Financial liabilities /
  Finanzschulden / verzinsliche Finanzschulden»: это долг целиком, берём строку как есть (долгосрочная и краткосрочная
  части — в свои поля). Аренда (lease) — отдельно, если выделена.
- **Только чистый процентный результат** («Zinsergebnis», «net financial result») без раздельных строк:
  `interest_expense` и `interest_income` пусто, в notes число нетто с адресом. Нетто в `interest_expense` не ставить.
  Если раздельные строки есть в примечании на отобранных страницах — брать оттуда.
- **Выручка = только аренда** (у компании нет продаж и услуг, «Umsatzerlöse» / «Revenues» — это арендная выручка):
  `rental_income` = эта строка. «Net rental income» / «Nettomieteinnahmen» — не `rental_income`.
- **Управляющая компания** (Patrizia и т.п.): `rental_income` — строка «Mieterlöse», если есть; нет — пусто,
  это не сомнение.
`unsure` — только если на странице есть ДВА разных числа-кандидата и правило выше не решает, какое верное, либо
не уверен в столбце или единицах.
