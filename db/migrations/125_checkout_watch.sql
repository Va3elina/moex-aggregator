-- 125: алерт «попытка оплаты не прошла» — наблюдение за открытыми формами оплаты.
--
-- Дата: 2026-12-04
-- Банк присылает вебхуки только на AUTHORIZED / CONFIRMED / REJECTED / REFUNDED.
-- Форма, на которой клиент ввёл карту и застрял на 3DS, через час молча уходит
-- в DEADLINE_EXPIRED, а у нас подписка так и висит pending: ни события, ни
-- сообщения в FRAME · Касса. Так 2 декабря клиент из Беларуси (user 305)
-- четыре раза упёрся в страницу 3DS, а в чат не пришло ничего.
--
-- Оркестратор раз в 15 минут спрашивает у банка статус свежих форм
-- (api/billing/admin_notify.watch_checkouts) и запоминает самую дальнюю стадию:
-- после истечения GetState отдаёт только DEADLINE_EXPIRED, и «дошёл до 3DS»
-- иначе не восстановить. Форма умерла, а клиент успел ввести карту — событие
-- checkout_failed в billing_events, дальше обычная доставка.
--
-- Порядок с кодом: миграция ДО выкладки (без таблицы проход падает в лог,
-- остальной биллинг не задевает).
--   Get-Content db/migrations/125_checkout_watch.sql | ssh frame `
--     'docker exec -i frame-db-1 psql -U postgres -d moex_db'

CREATE TABLE IF NOT EXISTS checkout_watch (
    subscription_id  INTEGER PRIMARY KEY REFERENCES subscriptions(id) ON DELETE CASCADE,
    last_status      VARCHAR(32),
    peak_status      VARCHAR(32),
    error_code       VARCHAR(16),
    checks           INTEGER NOT NULL DEFAULT 0,
    first_checked_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    checked_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed           BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX IF NOT EXISTS billing_events_checkout_failed_uq
    ON billing_events (subscription_id) WHERE kind = 'checkout_failed';

COMMENT ON COLUMN billing_events.kind IS 'payment | trial_start | grant | payment_failed | autorenew_off | autorenew_on | retention | autopay_bound | refund | reversed | expired | method_unlinked | double_charge | paid_no_method | checkout_failed | digest_sent';
