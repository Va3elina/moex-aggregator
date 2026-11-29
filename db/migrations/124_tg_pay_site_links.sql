-- Привязка чата бота оплаты @FrameDataPayBot со стороны сайта (docs/tg-pay-bot.md, этап 6).
-- Вошедший на сайт человек жмёт «Подключить Telegram», сайт выдаёт токен,
-- ссылка t.me/FrameDataPayBot?start=link_<token>. Бот по /start находит токен
-- и привязывает чат к user_id. Вход на сайт через Telegram это не даёт (406-ФЗ):
-- токен создаётся только уже вошедшим пользователем.
CREATE TABLE IF NOT EXISTS tg_pay_site_links (
  token      VARCHAR(64) PRIMARY KEY,
  user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at TIMESTAMPTZ NOT NULL,
  used_at    TIMESTAMPTZ,
  chat_id    BIGINT
);
CREATE INDEX IF NOT EXISTS idx_tg_pay_site_links_user ON tg_pay_site_links(user_id);
