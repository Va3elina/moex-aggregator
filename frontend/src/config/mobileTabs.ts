/**
 * Нижняя панель мобильной версии: каталог индикаторов, закреплённые вкладки
 * и подсказка «закрепить вместо…».
 *
 * Внизу 4 закреплённых индикатора + пятая вкладка «Ещё». Набор по умолчанию
 * выбран по аналитике (окт–ноя 2026, мобильные сессии): Позиции 62%, Карта 56%,
 * Сделки 19%, Фонды 18%, Сила 16%, Баффет 13%, Капитал 10%, Сезон 8%.
 *
 * Хранение:
 *  - PINNED_KEY (`frame:` → синкается между устройствами через settingsSync) —
 *    выбор пользователя. Нет ключа = набор по умолчанию.
 *  - USAGE_KEY / SNOOZE_KEY (`frame_` → только это устройство) — дни, в которые
 *    открывали каждый индикатор, и отказ от подсказки.
 *
 * Вкладки сами НЕ переставляются: автоматика только предлагает замену
 * (getSuggestion), решает пользователь — иначе ломается мышечная память.
 */
import {
  Grid3X3, BarChart3, Wallet, Scale, Activity, CalendarDays, Banknote, ShoppingBag,
} from 'lucide-react';

export interface MobileTab {
  id: string;
  path: string;
  label: string;
  Icon: typeof BarChart3;
}

export const MOBILE_TABS: MobileTab[] = [
  { id: 'heatmap',     path: '/heatmap',     label: 'Карта',   Icon: Grid3X3 },
  { id: 'oi',          path: '/oi',          label: 'Позиции', Icon: BarChart3 },
  { id: 'fund-trades', path: '/fund-trades', label: 'Сделки',  Icon: ShoppingBag },
  { id: 'funds-money', path: '/funds-money', label: 'Фонды',   Icon: Wallet },
  { id: 'strength',    path: '/strength',    label: 'Сила',    Icon: Activity },
  { id: 'buffett',     path: '/buffett',     label: 'Баффет',  Icon: Scale },
  { id: 'cbr-flows',   path: '/cbr-flows',   label: 'Капитал', Icon: Banknote },
  { id: 'seasonality', path: '/seasonality', label: 'Сезон',   Icon: CalendarDays },
];

export const MAX_PINNED = 4;
export const DEFAULT_PINNED = ['heatmap', 'oi', 'fund-trades', 'funds-money'];

const PINNED_KEY = 'frame:mobile-tabs';
const USAGE_KEY = 'frame_mobile-tab-usage';
const SNOOZE_KEY = 'frame_mobile-tab-hint-snooze';
/** Событие для подписчиков в той же вкладке (storage-event ловит только другие). */
export const TABS_CHANGED_EVENT = 'frame:mobile-tabs-changed';

const USAGE_WINDOW_DAYS = 14;
/** Подсказываем, если раздел открывали минимум в столько разных дней за окно. */
const HINT_MIN_DAYS = 3;
const SNOOZE_DAYS = 30;
const DAY_MS = 86_400_000;

const byId = new Map(MOBILE_TABS.map((t) => [t.id, t]));
export const tabById = (id: string) => byId.get(id);

export function tabForPath(pathname: string): MobileTab | undefined {
  return MOBILE_TABS.find((t) => pathname === t.path || pathname.startsWith(t.path + '/'));
}

function readJson<T>(key: string): T | null {
  try {
    const raw = localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T) : null;
  } catch {
    return null;
  }
}

function writeJson(key: string, value: unknown) {
  try {
    localStorage.setItem(key, JSON.stringify(value));
  } catch { /* приватный режим / квота — панель просто не запомнится */ }
}

/** Закреплённые вкладки: валидные id, без дублей, не больше MAX_PINNED, хотя бы одна. */
export function readPinned(): string[] {
  const raw = readJson<unknown>(PINNED_KEY);
  if (!Array.isArray(raw)) return DEFAULT_PINNED;
  const ids = [...new Set(raw.filter((x): x is string => typeof x === 'string' && byId.has(x)))];
  return ids.length ? ids.slice(0, MAX_PINNED) : DEFAULT_PINNED;
}

export function writePinned(ids: string[]) {
  writeJson(PINNED_KEY, ids.slice(0, MAX_PINNED));
  window.dispatchEvent(new Event(TABS_CHANGED_EVENT));
}

export function resetPinned() {
  try { localStorage.removeItem(PINNED_KEY); } catch { /* noop */ }
  window.dispatchEvent(new Event(TABS_CHANGED_EVENT));
}

/** Локальная дата YYYY-MM-DD (день пользователя, а не UTC). */
function dayStr(ms: number): string {
  const d = new Date(ms);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
}
const windowStart = () => dayStr(Date.now() - (USAGE_WINDOW_DAYS - 1) * DAY_MS);

type Usage = Record<string, string[]>;

function readUsage(): Usage {
  const raw = readJson<Usage>(USAGE_KEY);
  return raw && typeof raw === 'object' ? raw : {};
}

/** Отметить, что сегодня открывали индикатор. Храним только дни за окно. */
export function recordVisit(id: string) {
  if (!byId.has(id)) return;
  const usage = readUsage();
  const day = dayStr(Date.now());
  const cutoff = windowStart();
  const days = (usage[id] ?? []).filter((d) => d >= cutoff);
  if (days.includes(day)) return;
  days.push(day);
  usage[id] = days;
  writeJson(USAGE_KEY, usage);
  window.dispatchEvent(new Event(TABS_CHANGED_EVENT));
}

function activeDays(usage: Usage, id: string): number {
  const cutoff = windowStart();
  return (usage[id] ?? []).filter((d) => d >= cutoff).length;
}

export interface TabSuggestion {
  add: MobileTab;
  /** Кого заменить; null — есть свободный слот. */
  replace: MobileTab | null;
}

/**
 * Предложить закрепить раздел, который открывают чаще самого редкого из
 * закреплённых. Не чаще одного раза в SNOOZE_DAYS после отказа.
 */
export function getSuggestion(pinned: string[]): TabSuggestion | null {
  const snoozeUntil = readJson<number>(SNOOZE_KEY);
  if (typeof snoozeUntil === 'number' && snoozeUntil > Date.now()) return null;

  const usage = readUsage();
  const candidate = MOBILE_TABS
    .filter((t) => !pinned.includes(t.id))
    .map((t) => ({ t, n: activeDays(usage, t.id) }))
    .filter((c) => c.n >= HINT_MIN_DAYS)
    .sort((a, b) => b.n - a.n)[0];
  if (!candidate) return null;

  if (pinned.length < MAX_PINNED) return { add: candidate.t, replace: null };

  // Самый редкий закреплённый; при равенстве — тот, что правее.
  let weakest: { id: string; n: number } | null = null;
  for (const id of pinned) {
    const n = activeDays(usage, id);
    if (!weakest || n <= weakest.n) weakest = { id, n };
  }
  if (!weakest || candidate.n <= weakest.n) return null;
  return { add: candidate.t, replace: byId.get(weakest.id) ?? null };
}

export function applySuggestion(pinned: string[], s: TabSuggestion) {
  const next = s.replace
    ? pinned.map((id) => (id === s.replace!.id ? s.add.id : id))
    : [...pinned, s.add.id];
  writePinned(next);
}

export function snoozeSuggestion() {
  writeJson(SNOOZE_KEY, Date.now() + SNOOZE_DAYS * DAY_MS);
  window.dispatchEvent(new Event(TABS_CHANGED_EVENT));
}
