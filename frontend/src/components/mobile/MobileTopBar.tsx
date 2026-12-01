/**
 * MobileTopBar — шапка вторичных мобильных экранов (Профиль, Тарифы,
 * методология, фолбэк-страницы без мобильной версии): только «← Назад».
 *
 * На главных экранах индикаторов шапки нет совсем: место отдано графику,
 * а профиль, уведомления, тема и тарифы переехали во вкладку «Ещё» нижней
 * панели (MobileMoreSheet). Заголовок экрана — MobilePageHeader страницы.
 */
import { ChevronLeft } from 'lucide-react';

interface MobileTopBarProps {
  onBack: () => void;
}

export default function MobileTopBar({ onBack }: MobileTopBarProps) {
  return (
    <div className="fm-topbar">
      <div className="fm-topbar-left">
        <button
          onClick={onBack}
          className="fm-back-btn"
          aria-label="Назад"
        >
          <ChevronLeft size={18} strokeWidth={2.4} />
          <span>Назад</span>
        </button>
      </div>
    </div>
  );
}
