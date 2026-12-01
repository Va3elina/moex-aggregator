/**
 * MobileAnomalySheet — bottom-sheet «Новости и сигналы» на мобиле. Тело ленты —
 * тот же AnomalyFeedPanel, что и в десктоп-дропдауне.
 *
 * Кнопки-колокола в шапке больше нет: лист открывается пунктом «Уведомления»
 * во вкладке «Ещё» нижней панели. Управляется ГЛОБАЛЬНЫМ bellOpen из
 * AnomalyContext, поэтому кнопка «Посмотреть» в дайджест-тосте
 * (setBellOpen(true)) открывает именно этот лист. Рендерится в портале на body
 * и переиспользует .fm-sheet* из mobile.css.
 */
import { useEffect } from 'react';
import { createPortal } from 'react-dom';
import { X } from 'lucide-react';
import { useAnomalies } from '../../contexts/AnomalyContext';
import { AnomalyFeedPanel } from './AnomalyFeedPanel';
import { t } from '../../i18n';

export default function MobileAnomalySheet() {
  const { markAllSeen, bellOpen, setBellOpen } = useAnomalies();

  // Открыли (откуда угодно — из «Ещё» или из тоста) — гасим бейдж.
  useEffect(() => {
    if (bellOpen) markAllSeen();
  }, [bellOpen, markAllSeen]);

  if (!bellOpen) return null;
  const close = () => setBellOpen(false);

  return createPortal(
    <>
      <div className="fm-sheet-backdrop" onClick={close} />
      <div className="fm-sheet" role="dialog" aria-label={t('Новости и сигналы')} style={{ maxHeight: '80dvh' }}>
        <div className="fm-sheet-handle" />
        <div className="fm-sheet-header">
          <span className="fm-sheet-title">{t('Новости и сигналы')}</span>
          <button className="fm-icon-btn" onClick={close} aria-label={t('Закрыть')}>
            <X size={16} strokeWidth={2.2} />
          </button>
        </div>
        <div className="fm-sheet-body">
          <AnomalyFeedPanel onClose={close} />
        </div>
      </div>
    </>,
    document.body,
  );
}
