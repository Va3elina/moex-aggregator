/**
 * MobileMoreSheet — лист вкладки «Ещё» нижней панели. Сюда переехало всё, что
 * раньше висело в мобильной шапке (профиль, уведомления, тема, акция/PLUS),
 * плюс все индикаторы и настройка закреплённых вкладок.
 *
 * Два режима: обычный (меню) и «Настроить панель» — выбор до 4 вкладок и их
 * порядок (стрелками: перетаскивание на телефоне капризное).
 */
import { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import {
  Bell, ChevronDown, ChevronRight, ChevronUp, Moon, Pin, SlidersHorizontal, Sun, User,
} from 'lucide-react';
import MobileSheet from './MobileSheet';
import {
  MOBILE_TABS, MAX_PINNED, applySuggestion, resetPinned, snoozeSuggestion, tabById, writePinned,
  type TabSuggestion,
} from '../../config/mobileTabs';
import { useAuth } from '../../contexts/AuthContext';
import { useTheme } from '../../contexts/ThemeContext';
import { useAnomalies } from '../../contexts/AnomalyContext';
import { useSale, isBlackFriday } from '../../hooks/useSale';
import { pricingUrlFrom } from '../../utils/purchaseSource';

interface Props {
  open: boolean;
  onClose: () => void;
  pinned: string[];
  suggestion: TabSuggestion | null;
  currentId?: string;
}

export default function MobileMoreSheet({ open, onClose, pinned, suggestion, currentId }: Props) {
  const [editing, setEditing] = useState(false);
  // Каждое открытие — с меню, а не с недонастроенной панели.
  const close = () => { setEditing(false); onClose(); };

  return (
    <MobileSheet
      open={open}
      onClose={close}
      title={editing ? 'Нижняя панель' : 'Ещё'}
      className="fm-more-sheet"
    >
      {editing
        ? <PanelEditor pinned={pinned} onDone={() => setEditing(false)} />
        : (
          <MoreMenu
            onClose={close}
            pinned={pinned}
            suggestion={suggestion}
            currentId={currentId}
            onEdit={() => setEditing(true)}
          />
        )}
    </MobileSheet>
  );
}

function MoreMenu({ onClose, pinned, suggestion, currentId, onEdit }: {
  onClose: () => void;
  pinned: string[];
  suggestion: TabSuggestion | null;
  currentId?: string;
  onEdit: () => void;
}) {
  const navigate = useNavigate();
  const { user } = useAuth();
  const { theme, setTheme } = useTheme();
  const { unseenCount, setBellOpen } = useAnomalies();
  const sale = useSale();

  const go = (path: string) => { onClose(); navigate(path); };
  const userName = user?.display_name || user?.email;

  return (
    <div className="fm-more">
      {/* ── Аккаунт ── */}
      <Link to={user ? '/profile' : '/login'} className="fm-more-account" onClick={onClose}>
        <span className="fm-more-avatar" aria-hidden>
          {user?.avatar_url
            ? <img src={user.avatar_url} alt="" />
            : user ? (userName?.[0]?.toUpperCase() ?? <User size={16} />) : <User size={16} strokeWidth={2.2} />}
        </span>
        <span className="fm-more-account-text">
          <span className="fm-more-account-title">{user ? userName : 'Войти'}</span>
          <span className="fm-more-account-sub">{user ? 'Профиль и подписка' : 'Избранное и настройки на всех устройствах'}</span>
        </span>
        <ChevronRight size={16} className="fm-more-chevron" />
      </Link>

      {/* ── Подсказка закрепить ── */}
      {suggestion && (
        <div className="fm-more-hint" role="status">
          <p>
            Часто открываете «{suggestion.add.label}».{' '}
            {suggestion.replace
              ? <>Поставить вниз вместо «{suggestion.replace.label}»?</>
              : <>Добавить на нижнюю панель?</>}
          </p>
          <div className="fm-more-hint-actions">
            <button type="button" className="fm-more-btn fm-more-btn--primary"
              onClick={() => applySuggestion(pinned, suggestion)}>
              {suggestion.replace ? 'Заменить' : 'Добавить'}
            </button>
            <button type="button" className="fm-more-btn" onClick={snoozeSuggestion}>Не надо</button>
          </div>
        </div>
      )}

      {/* ── Акция / тарифы (раньше — кнопка в шапке; источник покупки тот же) ── */}
      {sale ? (
        <Link to={pricingUrlFrom('header')} className="fm-more-sale" onClick={onClose}>
          <span className="fm-more-sale-title">{isBlackFriday(sale) ? 'Чёрная пятница' : sale.title}</span>
          <span className="fm-more-sale-sub">Скидки до −{sale.pctMax}% на год подписки</span>
          <ChevronRight size={16} />
        </Link>
      ) : (
        <Link to={pricingUrlFrom('header')} className="fm-more-row" onClick={onClose}>
          <span className="fm-more-plus">PLUS</span>
          <span className="fm-more-row-label">Тарифы и подписка</span>
          <ChevronRight size={16} className="fm-more-chevron" />
        </Link>
      )}

      {/* ── Все индикаторы ── */}
      <div className="fm-more-section-head">
        <span>Индикаторы</span>
        <button type="button" className="fm-more-link" onClick={onEdit}>
          <SlidersHorizontal size={13} strokeWidth={2.4} /> Настроить панель
        </button>
      </div>
      <div className="fm-more-grid">
        {MOBILE_TABS.map((tab) => {
          const Icon = tab.Icon;
          return (
            <button
              key={tab.id}
              type="button"
              className={`fm-more-tile ${tab.id === currentId ? 'active' : ''}`}
              onClick={() => go(tab.path)}
              aria-current={tab.id === currentId ? 'page' : undefined}
            >
              <Icon size={18} strokeWidth={2.2} />
              <span>{tab.label}</span>
              {pinned.includes(tab.id) && (
                <Pin size={10} strokeWidth={2.6} className="fm-more-tile-pin" aria-label="На панели" />
              )}
            </button>
          );
        })}
      </div>

      {/* ── Уведомления и тема ── */}
      <div className="fm-more-list">
        <button type="button" className="fm-more-row" onClick={() => { onClose(); setBellOpen(true); }}>
          <Bell size={18} strokeWidth={2.2} />
          <span className="fm-more-row-label">Новости и сигналы</span>
          {unseenCount > 0 && <span className="fm-more-badge">{unseenCount > 9 ? '9+' : unseenCount}</span>}
          <ChevronRight size={16} className="fm-more-chevron" />
        </button>
        <div className="fm-more-row">
          {theme === 'editorial-dark' ? <Moon size={18} strokeWidth={2.2} /> : <Sun size={18} strokeWidth={2.2} />}
          <span className="fm-more-row-label">Тема</span>
          <div className="fm-more-seg" role="radiogroup" aria-label="Тема">
            <button type="button" role="radio" aria-checked={theme === 'editorial-light'}
              className={theme === 'editorial-light' ? 'on' : ''} onClick={() => setTheme('editorial-light')}>
              Светлая
            </button>
            <button type="button" role="radio" aria-checked={theme === 'editorial-dark'}
              className={theme === 'editorial-dark' ? 'on' : ''} onClick={() => setTheme('editorial-dark')}>
              Тёмная
            </button>
          </div>
        </div>
      </div>
    </div>
  );
}

function PanelEditor({ pinned, onDone }: { pinned: string[]; onDone: () => void }) {
  const full = pinned.length >= MAX_PINNED;

  const toggle = (id: string) => {
    if (pinned.includes(id)) {
      if (pinned.length > 1) writePinned(pinned.filter((x) => x !== id));
    } else if (!full) {
      writePinned([...pinned, id]);
    }
  };
  const move = (i: number, dir: -1 | 1) => {
    const j = i + dir;
    if (j < 0 || j >= pinned.length) return;
    const next = [...pinned];
    [next[i], next[j]] = [next[j], next[i]];
    writePinned(next);
  };
  const unpinned = MOBILE_TABS.filter((t) => !pinned.includes(t.id));

  return (
    <div className="fm-more">
      <p className="fm-more-note">
        Внизу — до {MAX_PINNED} разделов, остальные открываются из «Ещё».
        {' '}Стрелками меняйте порядок.
      </p>

      <div className="fm-more-list">
        {pinned.map((id, i) => {
          const tab = tabById(id);
          if (!tab) return null;
          const Icon = tab.Icon;
          return (
            <div key={id} className="fm-more-row">
              <input type="checkbox" checked onChange={() => toggle(id)}
                disabled={pinned.length <= 1} aria-label={`Убрать «${tab.label}» с панели`} />
              <Icon size={18} strokeWidth={2.2} />
              <span className="fm-more-row-label">{tab.label}</span>
              <button type="button" className="fm-more-arrow" onClick={() => move(i, -1)}
                disabled={i === 0} aria-label={`Сдвинуть «${tab.label}» левее`}>
                <ChevronUp size={16} strokeWidth={2.4} />
              </button>
              <button type="button" className="fm-more-arrow" onClick={() => move(i, 1)}
                disabled={i === pinned.length - 1} aria-label={`Сдвинуть «${tab.label}» правее`}>
                <ChevronDown size={16} strokeWidth={2.4} />
              </button>
            </div>
          );
        })}
      </div>

      <div className="fm-more-section-head">
        <span>{full ? `Чтобы добавить, сначала уберите один из ${MAX_PINNED}` : 'Можно добавить'}</span>
      </div>
      <div className="fm-more-list">
        {unpinned.map((tab) => {
          const Icon = tab.Icon;
          return (
            <label key={tab.id} className={`fm-more-row ${full ? 'is-muted' : ''}`}>
              <input type="checkbox" checked={false} onChange={() => toggle(tab.id)}
                disabled={full} />
              <Icon size={18} strokeWidth={2.2} />
              <span className="fm-more-row-label">{tab.label}</span>
            </label>
          );
        })}
      </div>

      <div className="fm-more-hint-actions" style={{ padding: '4px 16px 16px' }}>
        <button type="button" className="fm-more-btn fm-more-btn--primary" onClick={onDone}>Готово</button>
        <button type="button" className="fm-more-btn" onClick={resetPinned}>Как было</button>
      </div>
    </div>
  );
}
