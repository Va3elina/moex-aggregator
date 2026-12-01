/**
 * MobileBottomRail — нижняя навигация мобильной версии: 4 закреплённых
 * индикатора + пятая вкладка «Ещё» (лист со всеми индикаторами, профилем,
 * уведомлениями, темой и тарифами — см. MobileMoreSheet).
 *
 * Пятая вкладка показывает текущий раздел, если он не закреплён (открыли
 * через «Ещё» или пришли по ссылке): иконка и подпись раздела, подсвечена
 * как активная — видно, где ты. Нажатие всё равно открывает лист.
 *
 * Точка на «Ещё» — есть непрочитанные уведомления или подсказка закрепить
 * раздел. Набор и порядок вкладок — config/mobileTabs.ts.
 */
import { useEffect, useState } from 'react';
import { Link, useLocation } from 'react-router-dom';
import { Menu } from 'lucide-react';
import { recordVisit, tabById, tabForPath, type MobileTab } from '../../config/mobileTabs';
import { useMobileTabs } from '../../hooks/useMobileTabs';
import { useAnomalies } from '../../contexts/AnomalyContext';
import MobileMoreSheet from './MobileMoreSheet';
import MobileAnomalySheet from '../anomaly/MobileAnomalySheet';

export default function MobileBottomRail() {
  const { pathname } = useLocation();
  const { pinned, suggestion } = useMobileTabs();
  const { unseenCount } = useAnomalies();
  const [moreOpen, setMoreOpen] = useState(false);

  const current = tabForPath(pathname);
  useEffect(() => {
    if (current) recordVisit(current.id);
  }, [current]);

  const pinnedTabs = pinned.map(tabById).filter((t): t is MobileTab => !!t);
  const overflowCurrent = current && !pinned.includes(current.id) ? current : null;
  const MoreIcon = overflowCurrent?.Icon ?? Menu;
  const hasDot = unseenCount > 0 || !!suggestion;

  return (
    <>
      <nav className="fm-bottomrail fm-bottomrail--tabs" aria-label="Разделы">
        {pinnedTabs.map((item) => {
          const isActive = current?.id === item.id;
          const Icon = item.Icon;
          return (
            <Link
              key={item.id}
              to={item.path}
              className={`fm-rail-item ${isActive ? 'active' : ''}`}
              aria-current={isActive ? 'page' : undefined}
              style={{ textDecoration: 'none' }}
            >
              <span className="fm-rail-ico">
                <Icon size={16} strokeWidth={2.2} />
              </span>
              <span className="fm-rail-label">{item.label}</span>
            </Link>
          );
        })}
        <button
          type="button"
          className={`fm-rail-item fm-rail-more ${overflowCurrent ? 'active' : ''}`}
          onClick={() => setMoreOpen(true)}
          aria-haspopup="dialog"
          aria-expanded={moreOpen}
          aria-label={overflowCurrent ? `${overflowCurrent.label}, другие разделы` : 'Ещё'}
        >
          <span className="fm-rail-ico">
            <MoreIcon size={16} strokeWidth={2.2} />
            {hasDot && <span className="fm-rail-dot" aria-hidden />}
          </span>
          <span className="fm-rail-label">{overflowCurrent?.label ?? 'Ещё'}</span>
        </button>
      </nav>

      <MobileMoreSheet
        open={moreOpen}
        onClose={() => setMoreOpen(false)}
        pinned={pinned}
        suggestion={suggestion}
        currentId={current?.id}
      />
      <MobileAnomalySheet />
    </>
  );
}
