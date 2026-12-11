---
name: moex-cbr-flows
description: Данные «Потоки капитала» (/cbr-flows) из отчёта ОРФР ЦБ — автосканер cbr.ru (с 11.12.2026) и ручной ингест как запасной путь. Use when user says «пришёл файл ОРФР», «обнови потоки капитала», «загрузи cbr-flows», «новый обзор рисков ЦБ», «данные по участникам биржи», or присылает ORFR xlsx. Covers автосканер signals/cbr_orfr_scan.py, сообщения Дежурного «формат изменился», ручную загрузку XLSX, формат-дрейф листов ЦБ, обязательную чистку кэша, заморозку FX-таба.
---

# /cbr-flows — потоки участников биржи (ОРФР ЦБ)

Индикатор «Потоки капитала», 3 таба: stocks/ofz/fx. Источник — ежемесячный
**«Обзор рисков финансовых рынков» (ОРФР)** ЦБ: https://cbr.ru/analytics/finstab/orfr/ .
Таблица `cbr_flows` (unique `(instrument_type, period_end_date, category)`, idempotent).
Роутер `api/routers/cbr_flows.py`, фетчер `CBR/fetch_orfr_flows.py`.

## РЕЖИМ — АВТО (с 2026-12-11, по просьбе Вадима)
Ручной режим 09.06–11.12.2026 (cbr.ru таймаутил с сервера) кончился тем, что ноябрьский пост
ушёл только после ручной заливки. Теперь host-cron:
`40 7,11,15 * * * /bin/bash /opt/frame/signals/cbr_orfr_scan.sh >> /opt/frame/logs/cbr_orfr_scan.log 2>&1`
- `signals/cbr_orfr_scan.py`: страница https://cbr.ru/analytics/finstab/orfr/ → свежий `ORFR_YYYY-M.xlsx`
  (ссылки есть только на этой странице; на странице выпуска `/analytics/fin_stab/orfr/ORFR_…/` — лишь PDF)
  → архив `/opt/frame/data/orfr/` → `fetch_orfr_flows --xlsx --expect YYYY-MM --strict` в оркестраторе →
  чистка кэша → сверка БД → ✅ Дежурному. Карточки/рассылку дальше делают cbr_flows_notify и data_release_scan.
- `--strict` (validate()): оба листа, ровно 7 групп участников (EXPECTED_CATEGORIES), последний месяц = ожидаемый,
  не нули. Не прошёл → exit 3, в БД НЕ пишем, Дежурному «⚠️ формат изменился» один раз на файл (sha256).
  Чинить: правка SHEETS_CONFIG / CATEGORY_CANON / EXPECTED_CATEGORIES → PR → следующий запуск зальёт сам.
- Шум: сайт ЦБ не открылся — тревога только если больше суток; нет обзора за прошлый месяц к 20-му — одно
  напоминание (декабрь не ждём: ЦБ выпускает его вместе с январём). Падение процесса — `signals/cron_guard.py`.
- Проверка формата свежего файла руками: `signals/cbr_orfr_scan.sh --dry-run --force` (в БД не пишет, в бот не шлёт).

## Ручная загрузка (запасной путь: Вадим прислал файл)
```bash
# 1. Файл на прод → в оркестратор (writable rootfs, есть deps+DB; api read-only — туда нельзя)
scp ORFR_YYYY-M.xlsx root@103.88.243.232:/tmp/
ssh -o IdentitiesOnly=yes -o IdentityAgent=none -o ConnectTimeout=30 -i ~/.ssh/id_ed25519 root@103.88.243.232 '
  docker cp /tmp/ORFR_YYYY-M.xlsx frame-orchestrator-1:/tmp/X.xlsx &&
  docker exec frame-orchestrator-1 python3 -m CBR.fetch_orfr_flows --xlsx /tmp/X.xlsx 2>&1 | tail -20 &&
  # 2. ОБЯЗАТЕЛЬНО почистить кэш (иначе API отдаёт старое до 1ч).
  #    ⚠️ Redis ПОД ПАРОЛЕМ — голый redis-cli падает NOAUTH. Пароль берём из
  #    REDIS_URL api-контейнера (имя динамическое → резолвим по label):
  PW=$(docker exec $(docker ps -q -f label=com.docker.compose.service=api | head -1) printenv REDIS_URL | sed -E "s#.*://:([^@]+)@.*#\1#") &&
  docker exec -e REDISCLI_AUTH="$PW" frame-redis-1 redis-cli --scan --pattern "cbr_flows:*" |
    xargs -r docker exec -e REDISCLI_AUTH="$PW" frame-redis-1 redis-cli del
'
# 3. Verify — в periods[-1] нужный месяц, updated_at ≈ время ингеста
curl -s "https://xn--80aklbnczmv.xn--p1ai/api/cbr-flows?type=stocks" | head -c 300
```

## ⚠️ Формат-дрейф ЦБ (КРИТИЧНО — главная причина сбоев парса)
Имена листов ЦБ меняются. Фетчер резолвит лист по точному имени → fallback regex
заголовка (`resolve_sheet_name` + `title_re` в `SHEETS_CONFIG`). Маркеры рынков:
- **РА** = акции, **РО** = ОФЗ, **РК** = корпбонды, **РВ** = валюта.
- До апр-2026: номера фигур (`рис. 32`=акции, `рис. 14`=ОФЗ). С `ORFR_2026-5` (май) —
  семантические имена (`РА По участникам`, `РО По участникам`), отчёт переструктурирован (43 листа).
Если парс упал «лист не найден» → открыть xlsx, найти новое имя листа-«По участникам»,
дополнить `SHEETS_CONFIG` (точное имя + regex-fallback) → ветка → PR (правка в `CBR/`
пересоберёт orchestrator).

## FX заморожен на апреле-2026 (знать, не «чинить»)
ЦБ УБРАЛ разбивку валют по участникам (`РВ По участникам` больше нет). fx-таб показывает
историю по апрель, новых данных НЕТ — это не баг парсера. Открытый вопрос (решение Вадима):
freeze / скрыть таб / remap на новые РВ-серии. Потенциальная фича — 4-й таб «Корпоблигации»
из `РК Операции участников`.

Связано: [[cbr_flows]], [[indicator_patterns]], [[data_sources]].
