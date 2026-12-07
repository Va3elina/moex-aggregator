-- 126: задания для рутин-оценщиков бумажного бота прогнозов (повтор схемы v5, /opt/zhenya-v5 на хосте).
-- Хост-скрипт кладёт сюда текст задания и ставит рутину в общую очередь routine_queue;
-- рутина читает задание через /api/internal/predbot/jobs/{id} и отдаёт JSON-ответ туда же.
-- Сама стратегия (отбор рынков, пороги, промпты) живёт только на хосте — в репозитории её нет.
CREATE TABLE IF NOT EXISTS predbot_jobs (
    id          BIGSERIAL PRIMARY KEY,
    name        VARCHAR(80)  NOT NULL,          -- 2026-12-08/opus_0
    routine     VARCHAR(40)  NOT NULL,          -- PREDBOT_OPUS / PREDBOT_FABLE
    prompt      TEXT         NOT NULL,
    status      VARCHAR(12)  NOT NULL DEFAULT 'wait' CHECK (status IN ('wait', 'done', 'cancelled')),
    answer      JSONB,
    queue_id    BIGINT,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    answered_at TIMESTAMPTZ,
    UNIQUE (name)
);
