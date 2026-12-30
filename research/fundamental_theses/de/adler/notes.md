# Adler Group S.A. (slug `adler`) — заметки по скачиванию (13.12.2026)

## Источник
- IR-сайт: https://www.adler-group.com/en/investors/publications/financial-results — обычный HTML (TYPO3), все ссылки
  на PDF/ZIP в одной странице (фильтр по годам 2017–2026). Скачано curl, пауза 1,2 с.
- Дат публикации на сайте нет → в pubdates.csv дата = CreationDate PDF (pdfinfo); все даты позже конца периода.
- Язык: английский (как просили; немецкие версии на /investors/veroeffentlichungen/finanzergebnisse есть только
  частично — 2017–2022 и не все периоды).

## Юрлицо и переименование
- Одно и то же юрлицо (ISIN LU1250154413): ADO Properties S.A. (IPO июль 2015, Люксембург) → Adler Group S.A.
  (переименование 2020 после покупки Adler Real Estate и Consus). Отчёты 2017–Q2 2020 — под именем ADO Properties
  (файлы ADO_*_Presentation), с Q3 2020 — Adler Group.
- Валюта EUR, стандарт IFRS (EU), год = календарный.

## Что есть
- 36 периодов: FY2017 и Q1 2018 … 9M 2026 без пропусков; отчёт + презентация к каждому периоду.
- ESEF (zip): FY2020–FY2025 (6 шт.).
- FY2022 и FY2023: на сайте две версии годового отчёта —
  - `report_superseded__…` — первая, НЕаудированная публикация (PDF создан 24.04.2023 и 06.05.2024);
  - `report__…_audited.pdf` — аудированная версия (PDF создан 26.09.2024).
  В pubdates.csv дата периода = первая (неаудированная) версия; дата аудированной — здесь.

## Чего нет и почему
- FY2015, FY2016, H1/9M 2015, Q1–9M 2016, Q1–9M 2017 (история ADO Properties до FY2017): на текущем сайте нет.
  Старый сайт ado.properties есть в web.archive.org, но все снимки PDF — из Common Crawl, обрезаны ровно на 1 МБ
  (битые, pdfinfo не открывает) — скачанные удалены. LuxSE (OAM) и unternehmensregister.de — не нашёл быстрого
  пути без ручного поиска; не делал.
- Q1 2015 не существует (IPO в июле 2015).

## Аудиторские заключения (только факт по тексту отчётов)
- FY2021 (`LU1250154413-JA-2021-PN-EQ-E-00.pdf`, аудитор KPMG Luxembourg): в отчёте раздел «Disclaimer of opinion» /
  «Basis for Disclaimer of opinion» — аудитор отказался выразить мнение по консолидированной отчётности.
  В отчётах FY2022/FY2023 сказано: в апреле 2022 KPMG Luxembourg S.A. и KPMG AG выпустили disclaimer of opinion
  по отдельной и консолидированной отчётности Adler Group и Adler RE за 2021 год.
- FY2022 и FY2023: сначала опубликованы без аудита (superseded-версии без заключения), аудированные версии —
  с разделом «Opinion» («In our opinion, the accompanying consolidated financial statements give a true and fair
  view…»), без оговорок по тексту.
- FY2024, FY2025: заключение «Opinion» без оговорок; в тексте упомянут PricewaterhouseCoopers.
- FY2017–FY2020: слов «qualified/disclaimer/adverse opinion» в тексте нет.

## Adler Real Estate AG (отдельное юрлицо) — НЕ качали
- На сайте есть раздел https://www.adler-group.com/en/investors/publications/adler-real-estate/financial-reports
  (видны Geschäftsbericht 2022 geprüft, Einzelabschluss 2022, ESEF 2022, фильтр по годам).

## Проверка
- 80 файлов (74 PDF + 6 ZIP), все: `file`=PDF/zip, > 50 КБ, pdfinfo / unzip -t открываются. Объём ≈ 252 МБ.
