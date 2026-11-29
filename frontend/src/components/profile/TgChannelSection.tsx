/**
 * TgChannelSection — закрытый Telegram-канал Фрейма в профиле (docs/tg-pay-bot.md, этап 6).
 *
 * Канал входит в тарифы Канал, Basic и Pro. Пускает в него бот @FrameDataPayBot,
 * поэтому купившему на сайте нужно один раз привязать Telegram: сайт выдаёт
 * одноразовую ссылку t.me/<bot>?start=link_<token>, бот по ней узнаёт аккаунт.
 * Это не вход через Telegram (406-ФЗ): токен создаёт уже вошедший пользователь.
 */
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { Send } from 'lucide-react';
import { apiFetch } from '../../services/api';
import { pricingUrlFrom } from '../../utils/purchaseSource';

interface TgPayStatus {
  linked: boolean;
  channel_access: boolean;
  bot_url: string;
}

export default function TgChannelSection() {
  const { t } = useTranslation();
  const [st, setSt] = useState<TgPayStatus | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    let alive = true;
    apiFetch('/api/tg-pay/status')
      .then((r) => (r.ok ? r.json() : null))
      .then((d) => { if (alive && d) setSt(d); })
      .catch(() => {});
    return () => { alive = false; };
  }, []);

  if (!st) return null;

  const connect = async () => {
    // Окно открываем сразу, в обработчике клика: после await браузер счёл бы
    // его всплывающим и заблокировал.
    const win = window.open('', '_blank');
    setBusy(true);
    try {
      const r = await apiFetch('/api/tg-pay/link', { method: 'POST' });
      const d = r.ok ? await r.json() : null;
      if (d?.url) {
        if (win) win.location.href = d.url;
        else window.location.href = d.url;
      } else {
        win?.close();
      }
    } catch {
      win?.close();
    } finally {
      setBusy(false);
    }
  };

  const btn = {
    backgroundColor: 'var(--bg-secondary)',
    color: 'var(--text-primary)',
    border: '1.5px solid var(--text-primary)',
  };

  return (
    <div>
      <h2 className="text-lg font-semibold flex items-center gap-2 mb-3" style={{ color: 'var(--text-primary)' }}>
        <Send size={20} style={{ color: 'var(--accent)' }} />
        {t('Закрытый Telegram-канал')}
      </h2>
      {st.channel_access ? (
        <>
          <p className="text-sm mb-4" style={{ color: 'var(--text-secondary)' }}>
            {st.linked
              ? t('Telegram подключён. Ссылка на вход в канал есть в боте, команда /status.')
              : t('Канал входит в ваш тариф. Подключите Telegram, и бот пришлёт ссылку на вход.')}
          </p>
          <button
            onClick={connect}
            disabled={busy}
            className="inline-flex items-center gap-2 px-4 py-2 rounded-full text-sm font-medium transition-opacity hover:opacity-90 disabled:opacity-50"
            style={btn}
          >
            {st.linked ? t('Открыть бота') : t('Подключить Telegram')}
          </button>
        </>
      ) : (
        <>
          <p className="text-sm mb-4" style={{ color: 'var(--text-secondary)' }}>
            {t('Входит в тарифы Канал, Basic и Pro.')}
          </p>
          <Link
            to={pricingUrlFrom('profile', 'channel')}
            className="inline-flex items-center gap-2 px-4 py-2 rounded-full text-sm font-medium transition-opacity hover:opacity-90"
            style={btn}
          >
            {t('Тарифы')}
          </Link>
        </>
      )}
    </div>
  );
}
