
import type {
  Instrument,
  ChartResponse,
  ChartDeltaResponse,
  InstrumentGroup,
  StatsResponse,
  TopInstrumentsResponse
} from '../types';
import { t } from '../i18n';
import { viewHeaders } from './viewMode';

// Для Cloudflare Tunnel и локалки используем относительный /api через Vite proxy.
// При необходимости можно переопределить через VITE_API_BASE.
const API_BASE = (import.meta.env.VITE_API_BASE as string | undefined) ?? '';

/**
 * Проверяет, истекает ли JWT через < 60 сек.
 */
function isTokenExpiringSoon(token: string): boolean {
  try {
    const payload = JSON.parse(atob(token.split('.')[1]));
    return payload.exp * 1000 - Date.now() < 60_000;
  } catch { return true; }
}

/**
 * Mutex для refresh — только один refresh за раз.
 * Параллельные запросы ждут тот же промис.
 */
let refreshPromise: Promise<string | null> | null = null;

async function ensureFreshToken(): Promise<string | null> {
  const token = localStorage.getItem('access_token');
  // НЕ выходим при отсутствии access_token: 401-retry в apiFetch сначала
  // удаляет протухший access и зовёт нас за новым — ранний return null делал
  // retry мёртвым кодом (401 не восстанавливался). Если есть refresh_token —
  // рефрешим по нему; access не нужен.
  if (token && !isTokenExpiringSoon(token)) return token;
  if (!token && !localStorage.getItem('refresh_token')) return null;

  // Если refresh уже идёт — ждём его
  if (refreshPromise) return refreshPromise;

  refreshPromise = (async () => {
    const refreshToken = localStorage.getItem('refresh_token');
    if (!refreshToken) return null;
    try {
      const resp = await fetch('/api/auth/refresh', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ refresh_token: refreshToken }),
      });
      if (resp.ok) {
        const tokens = await resp.json();
        localStorage.setItem('access_token', tokens.access_token);
        localStorage.setItem('refresh_token', tokens.refresh_token);
        return tokens.access_token as string;
      }
    } catch { /* ignore */ }
    return null;
  })().finally(() => { refreshPromise = null; });

  return refreshPromise;
}

/** Дефолтный таймаут запроса (мс). Тяжёлые холодные эндпоинты (OI-чарт редкого
 * фьючерса, heatmap) укладываются в пару секунд после фиксов; 20с — потолок,
 * за которым висящий запрос точно стоит оборвать, чтобы не крутить спиннер
 * вечно. nginx upstream timeout — 60с, мы обрываем раньше и показываем ошибку. */
const DEFAULT_TIMEOUT_MS = 20000;
/** Отчёты /admin/stats: страница шлёт их разом, на длинном периоде под нагрузкой
 * они дольше 20с; nginx держит до 60с. */
const ADMIN_REPORT_TIMEOUT_MS = 55000;

/** Ошибка таймаута — отличима от AbortError (отмена устаревшего запроса
 * stale-guard'ом) и от сетевых ошибок, чтобы UI показал «превышено время». */
export class TimeoutError extends Error {
  constructor(msg = t('Превышено время ожидания ответа сервера')) {
    super(msg);
    this.name = 'TimeoutError';
  }
}

/**
 * fetch с таймаутом через AbortController. Пробрасывает (форвардит) внешний
 * signal вызывающего (stale-guard / отмена при переключении актива): аборт
 * любого из двух обрывает запрос. Таймаут-аборт превращается в TimeoutError,
 * пользовательский аборт — остаётся AbortError.
 */
function fetchWithTimeout(url: string, init?: RequestInit, timeoutMs = DEFAULT_TIMEOUT_MS): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  const callerSignal = init?.signal;
  if (callerSignal) {
    if (callerSignal.aborted) controller.abort();
    else callerSignal.addEventListener('abort', () => controller.abort(), { once: true });
  }
  return fetch(url, { ...init, signal: controller.signal })
    .catch((err) => {
      // Оборвал таймер, а не вызывающий → это таймаут, а не отмена.
      if (controller.signal.aborted && !callerSignal?.aborted) {
        throw new TimeoutError();
      }
      throw err;
    })
    .finally(() => clearTimeout(timer));
}

/**
 * Обёртка над fetch с авторизацией и проактивным refresh.
 */
/** timeoutMs — для тяжёлых админских отчётов; по умолчанию DEFAULT_TIMEOUT_MS. */
export async function apiFetch(url: string, init?: RequestInit, timeoutMs = DEFAULT_TIMEOUT_MS): Promise<Response> {
  const token = await ensureFreshToken() || localStorage.getItem('access_token');
  // Вид админа «как пользователь» (services/viewMode) едет с каждым запросом:
  // бэкенд по нему отдаёт админу публичную версию цены.
  const headers: Record<string, string> = { ...viewHeaders() };
  if (token) headers['Authorization'] = `Bearer ${token}`;
  if (init?.headers) Object.assign(headers, init.headers);

  let response = await fetchWithTimeout(url, { ...init, headers }, timeoutMs);

  // Если всё равно 401 — пробуем refresh и retry
  if (response.status === 401 && token) {
    localStorage.removeItem('access_token'); // форсируем refresh
    const newToken = await ensureFreshToken();
    if (newToken) {
      const retryHeaders: Record<string, string> = { ...viewHeaders(), Authorization: `Bearer ${newToken}` };
      if (init?.headers) Object.assign(retryHeaders, init.headers);
      response = await fetchWithTimeout(url, { ...init, headers: retryHeaders }, timeoutMs);
    }
  }

  if (response.status === 403) {
    // 403 — это либо tier-restriction («… недоступен на тарифе …»), либо
    // отсутствие auth-token'а. Backend шлёт текст в ДВУХ форматах: envelope
    // {success:false,error:{message}} (текущий) ИЛИ legacy {detail}. Читаем ОБА —
    // иначе tier-текст терялся, throw был 'Доступ ограничен' (без слов «тарифе»/
    // «недоступ»), и handleTierError на странице не распознавал tier-403 →
    // показывал «Ошибка загрузки» вместо upgrade-промпта. Это корень для ВСЕХ
    // индикаторов через apiFetch (funds/OI/seasonality/…), не точечный.
    const data = await response.json().catch(() => ({} as Record<string, unknown>));
    const msg = (data as { detail?: string })?.detail
      || (data as { error?: { message?: string } })?.error?.message
      || t('Доступ ограничен');
    throw new Error(msg);
  }

  return response;
}

// ==================== AUTH ====================

/**
 * Кастомный error с HTTP status code — нужен AddEmailPage чтобы отличить
 * 409 (email занят другим аккаунтом → подсказать войти через другой провайдер)
 * от 400/500 (показать generic сообщение).
 */
export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
    this.name = 'ApiError';
  }
}

/**
 * Парсит error-ответ backend'а с учётом кастомной middleware-обёртки
 * `{"success":false,"error":{"code":N,"message":"..."}}` (api/middleware.py).
 * FastAPI default `{detail:"..."}` НЕ возвращается — все HTTPException
 * проходят через http_exception_handler middleware.
 *
 * У 422 message всегда «Ошибка валидации данных», а что именно не так — в
 * error.details[] (validation_exception_handler). Без раскрытия details юзер
 * видел заглушку и не мог понять, какое поле чинить.
 */
export async function parseApiError(response: Response, fallback: string): Promise<string> {
  try {
    return apiErrorFromBody(await response.json(), fallback);
  } catch {
    // Response body не JSON
    return fallback;
  }
}

/**
 * То же, но по УЖЕ распарсенному телу — для мест, где body прочитан заранее
 * (например, ответ нужен и при успехе, и при ошибке).
 */
export function apiErrorFromBody(data: unknown, fallback: string): string {
  const body = data as {
    error?: { message?: string; details?: { field?: string; message?: string }[] };
    detail?: string;
  };
  const details = body?.error?.details;
  if (Array.isArray(details) && details.length > 0) {
    const parts = details
      .map(d => (d?.field ? `${d.field}: ${d.message || t('некорректное значение')}` : d?.message))
      .filter(Boolean);
    if (parts.length > 0) return parts.join('; ');
  }
  if (typeof body?.error?.message === 'string' && body.error.message) return body.error.message;
  if (typeof body?.detail === 'string' && body.detail) return body.detail;
  return fallback;
}

/**
 * Привязка реального email к OAuth-аккаунту (для юзеров с synthetic email
 * вроде telegram_123@oauth.local). После успеха AuthContext'у нужно сделать
 * refreshUser() чтобы подтянуть свежий /me — requires_email_setup станет false.
 */
export async function addEmail(email: string): Promise<void> {
  const response = await apiFetch(`${API_BASE}/api/auth/add-email`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email }),
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось привязать email'));
    throw new ApiError(response.status, message);
  }
}

/**
 * Подтверждение email 6-значным кодом из письма. После успеха AuthContext'у
 * нужно refreshUser() — is_verified станет true, баннер в профиле исчезнет.
 */
export async function verifyEmail(code: string): Promise<void> {
  const response = await apiFetch(`${API_BASE}/api/auth/verify-email`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ code }),
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось подтвердить email'));
    throw new ApiError(response.status, message);
  }
}

/** Повторная отправка кода подтверждения. Бэкенд держит кулдаун 60с → 429. */
export async function resendVerification(): Promise<void> {
  const response = await apiFetch(`${API_BASE}/api/auth/resend-verification`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось отправить код'));
    throw new ApiError(response.status, message);
  }
}

/**
 * Запрос кода для смены забытого пароля.
 *
 * Бэкенд отвечает 204 и когда аккаунта нет — намеренно, чтобы форма не работала
 * оракулом «зарегистрирован ли такой адрес». Поэтому UI после успеха говорит
 * «если аккаунт есть — код отправлен», а не «код отправлен».
 */
export async function requestPasswordReset(email: string): Promise<void> {
  const response = await apiFetch(`${API_BASE}/api/auth/password-reset/request`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email }),
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось отправить код'));
    throw new ApiError(response.status, message);
  }
}

/**
 * Проверка кода отдельным шагом — до того, как просить придумать пароль.
 * Неверный код тратит попытку так же, как в confirm.
 */
export async function verifyPasswordResetCode(email: string, code: string): Promise<void> {
  const response = await apiFetch(`${API_BASE}/api/auth/password-reset/verify`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email, code }),
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось проверить код'));
    throw new ApiError(response.status, message);
  }
}

/**
 * Смена пароля по коду. Гасит прежние сессии и возвращает НОВУЮ пару токенов —
 * человек попадает сразу в аккаунт, без повторного входа с только что
 * придуманным паролем.
 */
export async function confirmPasswordReset(
  email: string,
  code: string,
  newPassword: string,
): Promise<{ access_token: string; refresh_token: string }> {
  const response = await apiFetch(`${API_BASE}/api/auth/password-reset/confirm`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ email, code, new_password: newPassword }),
  });
  if (!response.ok) {
    const message = await parseApiError(response, t('Не удалось сменить пароль'));
    throw new ApiError(response.status, message);
  }
  return response.json();
}

// ==================== ИНСТРУМЕНТЫ ====================

export async function getInstruments(
  type?: string,
  group?: string
): Promise<{ instruments: Instrument[] }> {
  let url = `${API_BASE}/api/instruments`;
  const params = new URLSearchParams();

  if (type) params.append('type', type);
  if (group) params.append('group', group);

  if (params.toString()) {
    url += `?${params.toString()}`;
  }

  // apiFetch, а не голый fetch: «Изм. %» в пикере зависит от версии цены
  // зрителя (админ видит незамедленную) — бэкенду нужен токен.
  const response = await apiFetch(url);
  if (!response.ok) throw new Error('Failed to fetch instruments');

  const data = await response.json();

  if (Array.isArray(data)) {
    return { instruments: data };
  }
  return data;
}

/**
 * Получить один инструмент по sec_id (для резолва имени по тикеру
 * когда он пришёл из URL-параметра, например `?instrument=IMOEXF`).
 */
export async function getInstrument(secId: string): Promise<Instrument | null> {
  try {
    const response = await fetch(`${API_BASE}/api/instruments/${encodeURIComponent(secId)}`);
    if (!response.ok) return null;
    return await response.json();
  } catch {
    return null;
  }
}

// ==================== СКРИНЕР СИГНАЛОВ ОИ ====================

/** Строка скринера сигналов ОИ (дневные данные физлиц, T+1). */
export interface OiScreenerRow {
  sectype: string;
  name: string;
  group: string | null;           // Индексы / Валюта / Сырьё / Акции / Крипто
  front_secid: string | null;     // датированный фронт-контракт ('BRQ6')
  has_intraday: boolean;          // есть свежие 5-мин данные → сигнал считается интрадей
  oi: number;                     // валовый ОИ, контракты
  // Все «дельты» строки считаются за ОКНО ГОРИЗОНТА (день или 14 дней) — см.
  // OiScreenerResponse.window_days. В среднесрочной ленте это сдвиг за 2 недели.
  oi_delta_pct: number | null;    // Δ ОИ за окно, %
  net: number;                    // чистая позиция физлиц, контракты
  net_pct: number | null;         // net / (лонги+шорты), −100…+100
  net_pct_prev: number | null;    // перекос на начало окна (для «следа кометы»)
  delta_net: number | null;       // Δ чистой позиции за окно, контракты
  npart: number;                  // число участников группы (для подсказки illiquid)
  ratio: number | null;           // кратность |Δnet| к норме окна («в N× резче обычного»)
  direction: 'up' | 'down' | null;
  status: 'sharp' | 'normal' | 'illiquid' | 'nodata';
  // Новый рекорд перекоса сегодня (сильнейший период), null если нет.
  record: { kind: 'high' | 'low'; period: 'all' | '5y' | '4y' | '3y' | '2y' | '1y' | '6m' | '3m' } | null;
  // Истор. экстремум СЫРОЙ чистой позиции (контракты, за всё время + интрадей), null если нет.
  net_record: { kind: 'high' | 'low' } | null;
  signal_date: string;            // дата последних данных (T+1)
}

/** Горизонт ленты: short — движение за день, medium — сдвиг за 14 торговых дней. */
export type OiScreenerHorizon = 'short' | 'medium';

export interface OiScreenerResponse {
  // Пейволл ленты (гость/free, 2026-08-09). true → бэкенд отдал МАРКЕР без
  // строк: rows пуст ВСЕГДА, настоящих цифр в ответе нет. Фронт рисует
  // фейковый размытый скелетон + CTA (OiScreenerLocked) — под блюром нечего
  // «снять инспектором», потому что данные не покидали сервер.
  locked?: boolean;
  required_tier?: string;
  // Задержка ленты для гостя/free (2026-11-22, oi_screener.data_delay_hours=24):
  // строки посчитаны так, будто данных новее data_end ещё нет. У платных тиров
  // полей нет вовсе.
  delayed?: boolean;
  data_end?: string;
  signal_date: string | null;
  intraday_date: string | null;   // свежайший интрадей-бар (5-мин), если новее дневной; для честной подписи
  clgroup: 'FIZ' | 'YUR';
  horizon: OiScreenerHorizon;
  window_days: number;            // окно движения строки, торговых дней (1 или 14)
  sharp_ratio: number;            // порог «резко» для этого горизонта (2× / 3×)
  min_part: number;               // порог ликвидности группы (физ 50 / юр 15)
  rows: OiScreenerRow[];
}

export async function getOiScreener(
  clgroup: 'FIZ' | 'YUR' = 'FIZ',
  horizon: OiScreenerHorizon = 'short',
): Promise<OiScreenerResponse> {
  // apiFetch, а не голый fetch: с 2026-08-09 лента гейтится по тарифу, и без
  // Authorization бэкенд видел бы платника как гостя и отдавал locked-маркер.
  const response = await apiFetch(`${API_BASE}/api/oi/screener?clgroup=${clgroup}&horizon=${horizon}`);
  if (!response.ok) throw new Error('Failed to fetch OI screener');
  return response.json();
}

export async function getGroups(): Promise<{ groups: string[] }> {
  const response = await fetch(`${API_BASE}/api/instruments/groups`);
  if (!response.ok) throw new Error('Failed to fetch groups');

  const data = await response.json();

  if (Array.isArray(data)) {
    const groups = [...new Set(data.map((g: InstrumentGroup) => g.name || g.sectype))];
    return { groups };
  }
  return data;
}

export async function getInstrumentGroups(): Promise<InstrumentGroup[]> {
  const response = await fetch(`${API_BASE}/api/instruments/groups`);
  if (!response.ok) throw new Error('Failed to fetch instrument groups');
  return response.json();
}

// ==================== ГРАФИК ====================

export async function getChartData(
  secId: string,
  sectype: string,
  instType: string,
  interval: number,
  clgroup: string,
  showOi: boolean = true,
  period: string = '1y',
  // Явный отрезок истории — для оконной подачи в песочнице: грузим видимый
  // диапазон, а прошлое догружаем кусками при прокрутке влево. Оба конца
  // обязательны вместе (бэкенд трактует одиночный date_to как потолок
  // свежести тарифа, а не как границу окна).
  dateFrom?: string,
  dateTo?: string,
): Promise<ChartResponse> {
  const params = new URLSearchParams({
    sectype,
    inst_type: instType,
    interval: interval.toString(),
    clgroup,
    show_oi: showOi.toString(),
    period
  });
  if (dateFrom && dateTo) {
    params.set('date_from', dateFrom);
    params.set('date_to', dateTo);
  }

  const response = await apiFetch(`${API_BASE}/api/chart/${secId}?${params}`);
  if (!response.ok) throw new Error('Failed to fetch chart data');
  return response.json();
}

// Инкрементальный догруз графика по SSE-событию: только точки после since_*
// (килобайты) вместо полного ряда (5м/6м = 6.2 МБ). since_* — time последней
// ЗАКРЫТОЙ точки у клиента (live срезается перед вызовом).
export async function getChartDelta(
  secId: string,
  sectype: string,
  instType: string,
  interval: number,
  clgroup: string,
  showOi: boolean,
  sinceCandle: string,
  sinceOi: string | null,
): Promise<ChartDeltaResponse> {
  const params = new URLSearchParams({
    sectype,
    inst_type: instType,
    interval: interval.toString(),
    clgroup,
    show_oi: showOi.toString(),
    since_candle: sinceCandle,
  });
  if (sinceOi) params.set('since_oi', sinceOi);

  const response = await apiFetch(`${API_BASE}/api/chart/${secId}/delta?${params}`);
  if (!response.ok) throw new Error('Failed to fetch chart delta');
  return response.json();
}

// ==================== СТАТИСТИКА ====================

export async function getStats(
  period: string = '1w',
  clgroup: string = 'FIZ'
): Promise<StatsResponse> {
  const params = new URLSearchParams({
    period,
    clgroup,
  });

  const response = await fetch(`${API_BASE}/api/stats?${params}`);
  if (!response.ok) throw new Error('Failed to fetch stats');
  return response.json();
}

export async function getTopInstruments(
  period: string = '1w',
  clgroup: string = 'FIZ',
  limit: number = 10,
  sortBy: string = 'oi'
): Promise<TopInstrumentsResponse> {
  const params = new URLSearchParams({
    period,
    clgroup,
    limit: limit.toString(),
    sort_by: sortBy,
  });

  const response = await fetch(`${API_BASE}/api/stats/top?${params}`);
  if (!response.ok) throw new Error('Failed to fetch top instruments');
  return response.json();
}

// ==================== КАРТА РЫНКА ====================

export interface HeatmapStock {
  secId: string;
  name: string;
  sector: string;
  price: number;
  prev_close: number;
  change_1d: number;
  change_1w: number;
  change_1m: number;
  change_1y: number;
  volume_1d: number;
  volume_1w: number;
  volume_1m: number;
  value_1d: number;
  value_1w: number;
  value_1m: number;
  market_cap: number;
  weight?: number;
}

export interface HeatmapSector {
  name: string;
  stocks: HeatmapStock[];
  totalValue: number;
}

export interface HeatmapResponse {
  stocks: HeatmapStock[];
  sectors: HeatmapSector[];
  params: {
    size_by: string;
    color_by: string;
    group_by: string;
  };
  updated_at?: string;
  data_date?: string;   // ISO дата данных карты (последний торговый день, если торгов сегодня нет)
  is_live?: boolean;    // идёт ли сейчас торговая сессия
}

export async function getHeatmapData(
  sizeBy: string = 'value_1d',
  colorBy: string = 'change_1d',
  groupBy: string = 'sector'
): Promise<HeatmapResponse> {
  const params = new URLSearchParams({
    size_by: sizeBy,
    color_by: colorBy,
    group_by: groupBy
  });
  // apiFetch (не голый fetch) — endpoint /stocks tier-gated (Basic+).
  // Без Authorization-заголовка backend видит guest → 403 даже у admin'а.
  const response = await apiFetch(`${API_BASE}/api/heatmap/stocks?${params}`);
  if (!response.ok) throw new Error('Failed to fetch heatmap data');
  return response.json();
}

export async function getHeatmapImoex(
  colorBy: string = 'change_1w',
  groupBy: string = 'sector'
): Promise<HeatmapResponse> {
  const params = new URLSearchParams({
    color_by: colorBy,
    group_by: groupBy
  });
  // apiFetch для единообразия — /imoex бесплатный, но токен не помешает.
  const response = await apiFetch(`${API_BASE}/api/heatmap/imoex?${params}`);
  if (!response.ok) throw new Error('Failed to fetch IMOEX heatmap');
  return response.json();
}

/** Свежие цены карты рынка для живого обновления — только в незамедленной
 *  версии (админ). Остальным бэкенд отдаёт пустой объект: цена одна на день,
 *  закрытие 19:00. */
export async function getHeatmapPrices(): Promise<Record<string, number>> {
  const response = await apiFetch(`${API_BASE}/api/heatmap/prices`);
  if (!response.ok) return {};
  return response.json();
}

// ==================== ФОНДЫ ====================

export interface FundDataPoint {
  date: string;
  nav: number | null;
}

export interface FundInfo {
  fund_id: number;
  ticker: string;
  name: string;
  subcategory?: string | null;
  uk_id?: string | null;
  data: FundDataPoint[];
  /** Tier-gated: фонд недоступен в текущем тарифе (Free показывает только
   *  whitelist'овые с данными, остальные приходят с tier_locked=true и
   *  пустым data). Frontend рендерит их затемнёнными в FundsTable. */
  tier_locked?: boolean;
  /** Доходность фонда (total-return по pay = СЧА на пай + выплаты). Все периоды,
   *  чтобы молодые фонды (<1 года) показывали лучший доступный (m6/m3/m1) вместо «—».
   *  null-период = истории не хватает; весь returns null = битые данные источника. */
  returns?: { m1: number | null; m3: number | null; m6: number | null; y1: number | null; y5?: number | null } | null;
}

export interface FundHolding {
  name: string;
  weight: number;
}

export interface FundHoldingsResponse {
  fund_id: number;
  holdings: FundHolding[];
}

export interface IndexDataPoint {
  date: string;
  close: number | null;
}

export interface FundsChartResponse {
  category: string;
  category_name: string;
  period: string;
  funds: FundInfo[];
  total_nav: FundDataPoint[];
  index: {
    secid: string;
    data: IndexDataPoint[];
  };
}

export interface FundsSummaryCategory {
  category: string;
  name: string;
  index: string;
  funds_count: number;
  total_nav: number;
  total_nav_formatted: string;
  change_pct: number;
  last_date: string | null;
}

export interface FundsSummaryResponse {
  categories: FundsSummaryCategory[];
}

export type FundCategory = 'money_market' | 'stocks' | 'bonds' | 'gold' | 'yuan';
export type FundPeriod = '1w' | '1m' | '1y' | '3y' | 'all';

export async function getFundsChartData(
  category: FundCategory,
  period: FundPeriod = '1y'
): Promise<FundsChartResponse> {
  const params = new URLSearchParams({
    category,
    period
  });
  const response = await apiFetch(`${API_BASE}/api/funds/chart?${params}`);
  // tier-403 уже обрабатывает apiFetch (бросает текст «… недоступен на тарифе …»).
  // Здесь — только НЕ-403 4xx/5xx: пробрасываем detail/error.message, чтобы текст
  // ошибки не терялся (а не глоталось в генерик 'Failed to fetch').
  if (!response.ok) throw new Error(await apiErrorDetail(response, 'Failed to fetch funds chart data'));
  return response.json();
}

export async function getFundsSummary(): Promise<FundsSummaryResponse> {
  const response = await fetch(`${API_BASE}/api/funds/summary`);
  if (!response.ok) throw new Error('Failed to fetch funds summary');
  return response.json();
}

export async function getFundsCategories() {
  const response = await fetch(`${API_BASE}/api/funds/categories`);
  if (!response.ok) throw new Error('Failed to fetch funds categories');
  return response.json();
}

// Flows (притоки/оттоки)
export type FlowTimeframe = '1d' | '1w' | '1m' | '3m' | '1y';

export interface FlowDataPoint {
  period_start: string;
  period_end: string;
  flow: number;       // Нетто (млрд ₽)
  gross_in: number;   // Суммарный приток (>= 0, млрд ₽)
  gross_out: number;  // Суммарный отток (<= 0, млрд ₽)
  flow_pct: number;   // Нетто в %
}

/** Сглаживание потоков: '3m' — скользящая сумма за 3 месяца (rolling). */
export type FlowRolling = '3m';

export interface FundsFlowsResponse {
  category: string;
  timeframe: FlowTimeframe;
  period: string;
  rolling?: FlowRolling | null;
  flows: FlowDataPoint[];
}

export async function getFundsFlows(
  category: FundCategory,
  timeframe: FlowTimeframe = '1w',
  period: FundPeriod = '1y',
  fundIds?: number[],
  rolling?: FlowRolling
): Promise<FundsFlowsResponse> {
  const params = new URLSearchParams({ category, timeframe, period });
  if (fundIds && fundIds.length > 0) {
    params.set('fund_ids', fundIds.join(','));
  }
  if (rolling) params.set('rolling', rolling);
  const response = await apiFetch(`${API_BASE}/api/funds/flows?${params}`);
  // tier-403 ловит apiFetch (см. выше). Здесь — только НЕ-403 ошибки: detail/
  // error.message вместо генерик-текста.
  if (!response.ok) throw new Error(await apiErrorDetail(response, 'Failed to fetch funds flows'));
  return response.json();
}

// ==================== FUND HOLDINGS ====================

export async function getFundHoldings(fundId: number): Promise<FundHoldingsResponse> {
  const response = await apiFetch(`${API_BASE}/api/funds/holdings/${fundId}`);
  if (!response.ok) throw new Error('Failed to fetch fund holdings');
  return response.json();
}

// Публичная карточка фонда для «Деньги в фондах» (все категории). Форма ответа
// совпадает с FundTradesDetail → переиспользуем тот же модал. diff/summary тут
// всегда пустые; current_holdings заполнен только для stocks/bonds.
export async function getFundsDetail(fundId: number): Promise<FundTradesDetail> {
  const response = await apiFetch(`${API_BASE}/api/funds/detail/${fundId}`);
  if (response.status === 404) throw new Error(t('Фонд не найден'));
  if (!response.ok) throw new Error(t('Не удалось загрузить детали фонда'));
  return response.json();
}

// ==================== FUND CATALOG ====================

export interface CatalogFund {
  fund_id: number;
  ticker: string;
  name: string;
  category: string;
  subcategory: string | null;
  uk_id: string | null;
  last_nav: number | null;
  last_pay: number | null;
  last_date: string | null;
  return_1m: number | null;
  return_3m: number | null;
  return_6m: number | null;
  return_1y: number | null;
  holdings_count: number;
  top_holdings: FundHolding[];
}

export interface FundsCatalogResponse {
  funds: CatalogFund[];
  total: number;
}

export async function getFundsCatalog(): Promise<FundsCatalogResponse> {
  const response = await apiFetch(`${API_BASE}/api/funds/catalog`);
  if (!response.ok) throw new Error('Failed to fetch funds catalog');
  return response.json();
}

// ==================== MARKET BREADTH ====================

export interface BreadthStock {
  ticker: string;
  sector: string;
  price: number;
  ema: number;
  is_above: boolean;
  diff_percent: number;
}

export interface BreadthCurrentResponse {
  percent_above: number;
  count_above: number;
  count_total: number;
  ema_period: number;
  classification: 'overbought' | 'bullish' | 'neutral' | 'oversold';
  stocks: BreadthStock[];
}

export interface BreadthHistoryPoint {
  date: string;
  percent_above: number;
  count_above: number;
  count_total: number;
  imoex?: number;  // IMOEX close price for this date
}

export interface BreadthHistoryResponse {
  ema_period: number;
  data: BreadthHistoryPoint[];
  imoex: { date: string; close: number }[];
  /** USD-режим: долларовый ряд отстаёт от рублёвого (РТС и курс не торгуются
   *  на выходных и в нерабочие дни). Драйвит маркер «доллар не обновляется». */
  dollar_stale?: boolean;
  /** Дата последней доступной точки долларового ряда (для текста маркера). */
  data_date?: string | null;
}

export type BreadthUniverse = 'all' | 'imoex' | 'all_usd' | 'imoex_usd';

export async function getBreadthCurrent(
  emaPeriod: number = 200,
  universe: BreadthUniverse = 'all',
): Promise<BreadthCurrentResponse> {
  const params = new URLSearchParams({ ema_period: emaPeriod.toString(), universe });
  // apiFetch: цены акций в ответе — в версии цены зрителя (нужен токен).
  const response = await apiFetch(`${API_BASE}/api/breadth/current?${params}`);
  if (!response.ok) throw new Error('Failed to fetch market breadth');
  return response.json();
}

export async function getBreadthHistory(
  emaPeriod: number = 200,
  days: number = 365,
  universe: BreadthUniverse = 'all',
): Promise<BreadthHistoryResponse> {
  const params = new URLSearchParams({
    ema_period: emaPeriod.toString(),
    days: days.toString(),
    universe,
  });
  const response = await apiFetch(`${API_BASE}/api/breadth/history?${params}`);
  if (!response.ok) throw new Error('Failed to fetch breadth history');
  return response.json();
}

// ==================== BUFFETT INDICATOR ====================

export interface BuffettCapGdpPoint {
  date: string;
  buffett: number;
  buffett_raw: number;
  cap: number;
  gdp_ttm: number;
}

export interface BuffettCapGdpResponse {
  data: BuffettCapGdpPoint[];
  period: string;
}

export interface BuffettRatioPoint {
  date: string;
  ratio: number;
  m2: number;
  cap?: number;
}

export interface BuffettRatioResponse {
  data: BuffettRatioPoint[];
  period: string;
}

export type BuffettPeriod = '1m' | '1y' | '2y' | '3y' | '5y' | '10y' | '20y' | 'all';

/** Извлекает человекочитаемый текст ошибки из 4xx-ответа API.
 *  Backend оборачивает ошибки в envelope {success:false,error:{code,message}};
 *  legacy-роуты (FastAPI HTTPException) — в {detail}. Парсим оба. Без этого
 *  tier-403 (текст «… на тарифе …»/«… недоступ…») терялся → индикатор показывал
 *  «Ошибка загрузки данных» вместо upgrade-модалки (handleTierError матчит по
 *  тексту). Универсален — используется buffett и funds (chart/flows). */
async function apiErrorDetail(response: Response, fallback: string): Promise<string> {
  try {
    const body = await response.json();
    // Legacy FastAPI-формат: {detail: "..."}
    if (body && typeof body.detail === 'string' && body.detail) return body.detail;
    // Текущий envelope ошибок: {success:false, error:{code, message}}
    if (body?.error && typeof body.error.message === 'string' && body.error.message) {
      return body.error.message;
    }
  } catch { /* не JSON — отдаём fallback */ }
  return fallback;
}

export async function getBuffettCapGdp(
  period: BuffettPeriod = '3y',
  smooth: boolean = true,
  timeframe: string = '1m'
): Promise<BuffettCapGdpResponse> {
  const params = new URLSearchParams({
    period,
    smooth: smooth.toString(),
    timeframe
  });
  const response = await apiFetch(`${API_BASE}/api/buffett/cap-gdp?${params}`);
  if (!response.ok) throw new Error(await apiErrorDetail(response, 'Failed to fetch Buffett cap/gdp'));
  return response.json();
}

export async function getBuffettCapM2(
  period: BuffettPeriod = '3y',
  smooth: boolean = true,
  timeframe: string = '1m'
): Promise<BuffettRatioResponse> {
  const params = new URLSearchParams({ period, smooth: smooth.toString(), timeframe });
  const response = await apiFetch(`${API_BASE}/api/buffett/cap-m2?${params}`);
  if (!response.ok) throw new Error(await apiErrorDetail(response, 'Failed to fetch Buffett cap/m2'));
  return response.json();
}

// ==================== СЕЗОННОСТЬ ====================

export interface SeasonalityBar {
  label: string;
  key: number;
  avg_change: number;
  /** Стандартное отклонение по годам. Присутствует в monthly режиме. */
  std_change?: number;
  count: number;
}

export interface SeasonalityResponse {
  secid: string;
  mode: string;
  iterations: number;
  exclude_dividends: boolean;
  ex_dates_count: number;
  bars: SeasonalityBar[];
}

export type SeasonalityMode = 'intraday' | 'weekday' | 'monthday' | 'monthly';

export interface SeasonalityFilters {
  /** Учитывать годы ≥ значения (для «с 2015 г.») */
  sinceYear?: number;
  /** Исключить конкретные годы (legacy — оставлен для обратной совместимости) */
  excludeYears?: number[];
  /** Тип агрегации: 'avg' (по умолчанию) или 'median'.
   *  Кнопка «Без выбросов» теперь = aggType='median' (устойчива к выбросам). */
  aggType?: 'avg' | 'median';
}

export async function getSeasonality(
  secid: string,
  mode: SeasonalityMode = 'weekday',
  iterations: number = 90,
  excludeDividends: boolean = false,
  filters?: SeasonalityFilters,
): Promise<SeasonalityResponse> {
  const params = new URLSearchParams({
    secid,
    mode,
    iterations: iterations.toString(),
    exclude_dividends: excludeDividends.toString(),
  });
  if (filters?.sinceYear) params.set('since_year', filters.sinceYear.toString());
  if (filters?.excludeYears?.length) params.set('exclude_years', filters.excludeYears.join(','));
  if (filters?.aggType) params.set('agg_type', filters.aggType);
  const response = await apiFetch(`${API_BASE}/api/seasonality?${params}`);
  if (!response.ok) throw new Error('Failed to fetch seasonality');
  return response.json();
}

/** Активы, для которых физически нет часовых данных (см. api/routers/seasonality.py
 *  INDICES_WITH_INTRADAY) — используется, чтобы скрыть режим "Внутри дня" в пикере
 *  вместо тихого 404 при выборе несовместимой комбинации. Публичный эндпоинт,
 *  доступен без авторизации. */
export async function getSeasonalityIntradayUnsupported(): Promise<string[]> {
  const response = await apiFetch(`${API_BASE}/api/seasonality/intraday-unsupported`);
  if (!response.ok) throw new Error('Failed to fetch intraday-unsupported assets');
  const data: { secids: string[] } = await response.json();
  return data.secids;
}

export interface PricePoint {
  date: string;
  close: number;
  adjusted: number;
}

export interface DividendPoint {
  date: string;
  value: number;
}

export interface PriceChartResponse {
  secid: string;
  days: number;
  ex_dates_count: number;
  dividends: DividendPoint[];
  data: PricePoint[];
}

export async function getSeasonalityPrice(
  secid: string,
  days: number = 365,
): Promise<PriceChartResponse> {
  const params = new URLSearchParams({ secid, days: days.toString() });
  const response = await apiFetch(`${API_BASE}/api/seasonality/price?${params}`);
  if (!response.ok) throw new Error('Failed to fetch price chart');
  return response.json();
}

// --- Yearly seasonality ---

export interface YearlySeasonalityPoint {
  td: number;  // bucket index (0..251, calendar-aligned)
  month: number;
  avg_pct: number;
  /** Стандартное отклонение по годам в этом bucket'е (для ±1σ полосы) */
  std_pct?: number;
  years_count: number;
}

export interface YearlyCurrentPoint {
  td: number;
  month: number;
  pct: number;
  date: string;
}

export interface YearlySeasonalityResponse {
  secid: string;
  exclude_dividends: boolean;
  since_year?: number | null;
  excluded_years?: number[];
  average: YearlySeasonalityPoint[];
  current: YearlyCurrentPoint[];
  years_range: string;
  current_year: number;
  max_trading_days: number;
}

export interface AvailableYearsResponse {
  secid: string;
  min_year: number;
  max_year: number;
  years: number[];
}

export async function getSeasonalityYears(secid: string): Promise<AvailableYearsResponse> {
  const response = await apiFetch(`${API_BASE}/api/seasonality/available-years?secid=${encodeURIComponent(secid)}`);
  if (!response.ok) throw new Error('Failed to fetch available years');
  return response.json();
}

// MTD (Month-To-Date / "Зум на месяц") endpoint и types удалены —
// режим убран из UI Сезонности. Если потребуется вернуть, см. git history.

export async function getSeasonalityYearly(
  secid: string,
  excludeDividends: boolean = false,
  filters?: SeasonalityFilters,
): Promise<YearlySeasonalityResponse> {
  const params = new URLSearchParams({
    secid,
    exclude_dividends: excludeDividends.toString(),
  });
  if (filters?.sinceYear) params.set('since_year', filters.sinceYear.toString());
  if (filters?.excludeYears?.length) params.set('exclude_years', filters.excludeYears.join(','));
  if (filters?.aggType) params.set('agg_type', filters.aggType);
  const response = await apiFetch(`${API_BASE}/api/seasonality/yearly?${params}`);
  if (!response.ok) throw new Error('Failed to fetch yearly seasonality');
  return response.json();
}

// ═══════════════════════════════════════════════════════════════════
// Analytics — admin-only stats endpoint
// ═══════════════════════════════════════════════════════════════════

/** Период для admin-статистики: либо последние N дней, либо явные даты
 *  (YYYY-MM-DD по Москве, конец включительно). Даты приоритетнее. */
export interface AdminRange {
  days?: number;
  dateFrom?: string;
  dateTo?: string;
}

function rangeParams(params: URLSearchParams, r: AdminRange) {
  if (r.dateFrom && r.dateTo) {
    params.set('date_from', r.dateFrom);
    params.set('date_to', r.dateTo);
  } else if (r.days !== undefined) {
    params.set('days', String(r.days));
  }
}

export interface AnalyticsSummaryCore {
  /** Люди: аккаунт, иначе постоянный ID браузера, иначе вкладка (старые данные). */
  visitors: number;
  /** Визиты: разрыв активности больше 30 минут начинает новый (как в Метрике). */
  visits: number;
  pageviews: number;
  avg_visit_sec: number;
  median_visit_sec: number;
  /** Доля визитов с одним просмотром короче 15 сек, %. */
  bounce_pct: number | null;
  /** Посетители, у которых визиты были в 2+ разных дня периода. */
  returning: number;
  returning_pct: number | null;
  auth_visitors: number;
}

export interface AnalyticsStatsSummary extends AnalyticsSummaryCore {
  delta_visitors_pct: number | null;
  delta_visits_pct: number | null;
  delta_pageviews_pct: number | null;
  delta_avg_visit_sec: number | null;
  /** Изменение доли отказов в процентных пунктах. */
  delta_bounce_pp: number | null;
  delta_returning_pct: number | null;
}

export interface AnalyticsStats {
  date_from: string;
  date_to: string;
  period_days: number;
  prev_date_from: string;
  prev_date_to: string;
  segment: string;
  device: string;
  summary: AnalyticsStatsSummary;
  prev_summary: AnalyticsSummaryCore;
  trends: { date: string; visitors: number; visits: number; pageviews: number }[];
  top_pages: { path: string; visitors: number; views: number }[];
  top_assets: { secid: string; name: string | null; visitors: number; views: number; indicators: string[] }[];
  top_search: { secid: string; name: string | null; visitors: number; picks: number }[];
  top_exports: { indicator: string; count: number; visitors: number }[];
  mode_distribution: { mode: string; count: number; visitors: number }[];
  sources: { source: string; visits: number }[];
  devices: { device: string; visitors: number }[];
}

export async function getAnalyticsStats(opts: AdminRange & {
  segment?: string;
  device?: string;
}): Promise<AnalyticsStats> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  if (opts.segment) params.set('segment', opts.segment);
  if (opts.device) params.set('device', opts.device);
  const response = await apiFetch(`${API_BASE}/api/analytics/stats?${params}`, undefined, ADMIN_REPORT_TIMEOUT_MS);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch analytics stats');
  }
  return response.json();
}

export interface MetricaSummary {
  users: number;
  visits: number;
  pageviews: number;
  avg_visit_sec: number;
  bounce_pct: number;
  page_depth: number;
  new_users: number;
}

export interface MetricaRow { label: string; value: number; value2: number | null }

export type MetricaMetric = keyof MetricaSummary;

/** Показатели по дням (на длинных периодах по неделям) в разбивке по источникам
 *  трафика. period — итог за весь период по источнику: посетителей по дням не сложить. */
export interface MetricaBySource {
  group: 'day' | 'week';
  /** Начало каждого интервала; ends — его конец (отличается только у недель). */
  dates: string[];
  ends: string[];
  total: Record<MetricaMetric, number[]>;
  series: {
    id: string;
    name: string;
    period: Record<MetricaMetric, number>;
    values: Record<MetricaMetric, number[]>;
  }[];
}

/** Трафик из Яндекс Метрики (GET /api/analytics/metrica). connected=false —
 *  токена на сервере нет, либо Метрика его не принимает (тогда есть token_error).
 *  Любой отчёт может прийти null — тогда причина в errors. */
export interface MetricaReport {
  connected: boolean;
  token_error?: string;
  /** Сегмент к поисковым фразам не применён: Метрика прячет их при фильтре по аккаунту. */
  phrases_unsegmented?: boolean;
  /** Когда Метрика посчитала этот отчёт (ISO, UTC). Может быть старше 5 минут:
   *  тогда свежий уже считается в фоне и придёт при следующем запросе. */
  updated_at?: string | null;
  counter: string;
  date_from: string;
  date_to: string;
  prev_date_from: string;
  prev_date_to: string;
  errors?: Record<string, string>;
  summary?: MetricaSummary | null;
  prev_summary?: MetricaSummary | null;
  by_source?: MetricaBySource | null;
  sources?: MetricaRow[] | null;
  search_engines?: MetricaRow[] | null;
  search_phrases?: MetricaRow[] | null;
  referrers?: MetricaRow[] | null;
  social?: MetricaRow[] | null;
  cities?: MetricaRow[] | null;
  devices?: MetricaRow[] | null;
  browsers?: MetricaRow[] | null;
  entry_pages?: MetricaRow[] | null;
  pages?: MetricaRow[] | null;
}

/** Вступления в Telegram-каналы по дням и инвайт-ссылкам (GET /api/analytics/tg-joins).
 *  members — снимок числа подписчиков на день, null, если снимка за день нет. */
export interface TgJoinsReport {
  dates: string[];
  joins: number[];
  leaves: number[];
  members: (number | null)[];
  /** По ссылке: name — её название, period — вступило за период, stayed — из них ещё в канале. */
  series: { name: string; values: number[]; period: number; stayed: number }[];
  totals: {
    joins: number;
    leaves: number;
    net: number;
    prev_joins: number;
    prev_leaves: number;
    members_now: number | null;
    members_delta: number | null;
  };
  /** Первый день, с которого есть записи; null — записей ещё нет. */
  since: string | null;
  chats: { id: number; title: string | null }[];
  date_from: string;
  date_to: string;
}

export async function getTgJoins(range: AdminRange): Promise<TgJoinsReport> {
  const params = new URLSearchParams();
  rangeParams(params, range);
  const response = await apiFetch(`${API_BASE}/api/analytics/tg-joins?${params}`);
  if (!response.ok) throw new Error('Не удалось получить данные Telegram-канала');
  return response.json();
}

/** segment и device — те же, что у getAnalyticsStats: фильтры из шапки действуют и на Метрику. */
export async function getMetrica(range: AdminRange, segment = 'all', device = 'all'): Promise<MetricaReport> {
  const params = new URLSearchParams();
  rangeParams(params, range);
  params.set('segment', segment);
  params.set('device', device);
  const response = await apiFetch(`${API_BASE}/api/analytics/metrica?${params}`, undefined, ADMIN_REPORT_TIMEOUT_MS);
  if (!response.ok) throw new Error('Не удалось получить данные Метрики');
  return response.json();
}

export interface GrowthSourceGroup {
  /** Сколько человек из группы Метрика уже узнала по аккаунту. */
  seen: number;
  types: { label: string; value: number }[];
  sites: { label: string; value: number }[];
}

/** Воронка, удержание, постоянные гости и первые источники (GET /api/analytics/growth).
 *  Всегда без админов и по всем устройствам — про продукт целиком, а не про срез из шапки. */
export interface GrowthReport {
  date_from: string;
  date_to: string;
  totals: { registered: number };
  funnel: {
    /** Посетители за период по Метрике; null — Метрика не подключена. */
    visitors: number | null;
    registered: number;
    /** Из зарегистрированных за период — у кого после регистрации уже прошли сутки. */
    can_return: number;
    returned: number;
    paid: number;
    invite: number;
  };
  cohorts: {
    month: string;
    registered: number;
    can_return: number;
    returned: number;
    active_30: number;
    active_7: number;
    paid: number;
  }[];
  /** Удержание когортами: строка — месяц регистрации, колонка — сколько
   *  месяцев спустя, значение — сколько из когорты вернулось. */
  retention: {
    max_n: number;
    cohorts: {
      month: string;
      size: number;
      cells: { n: number; users: number; pct: number }[];
    }[];
  };
  guests: {
    since: string;
    total: number;
    /** Столько же гостей было за такой же предыдущий период. */
    prev_total: number;
    by_day: { date: string; guests: number }[];
    /** Сколько гостей заходило ровно в N разных дней. */
    days_hist: { days: number; guests: number }[];
    days2: number;
    days3: number;
    days7: number;
    top: {
      days: number;
      sessions: number;
      pageviews: number;
      first_seen: string;
      last_seen: string;
      device: string;
      assets: string[];
      pages: string[];
    }[];
  };
  /** Через какой призыв пришли к оплате (subscriptions.source, с 14.10.2026). */
  purchase_sources?: {
    since: string;
    paywall_shows: number;
    paywall_people: number;
    rows: {
      source: string;
      /** Начали оплату (людей), оплатили, выручка, пробные периоды. */
      started: number;
      paid: number;
      revenue: number;
      trials: number;
      /** Клики по призыву и разные люди, кликнувшие его. */
      clicks: number;
      people: number;
    }[];
    features: { source: string; feature: string; paid: number }[];
  };
  sources: {
    since: string;
    registered_total: number;
    paying_total: number;
    registered: GrowthSourceGroup;
    paying?: GrowthSourceGroup;
  } | null;
}

export async function getGrowth(range: AdminRange): Promise<GrowthReport> {
  const params = new URLSearchParams();
  rangeParams(params, range);
  const response = await apiFetch(`${API_BASE}/api/analytics/growth?${params}`, undefined, ADMIN_REPORT_TIMEOUT_MS);
  if (!response.ok) throw new Error('Не удалось посчитать воронку');
  return response.json();
}

// ═══════════════════════════════════════════════════════════════════
// Admin: Users panel
// (Funnel удалён 2026-07-16 вместе с бэкенд-эндпоинтом /api/analytics/funnel —
//  воронка не давала пользы и была самым дорогим запросом admin-stats.
//  Cohort / Realtime / A/B удалены ещё 2026-06-16.)
// ═══════════════════════════════════════════════════════════════════

export interface AdminUser {
  /** Когда в последний раз платил (без инвайтов, триалов и возвратов). */
  paid_at?: string | null;
  id: number;
  email: string;
  display_name: string | null;
  username: string | null;
  role: string;
  is_active: boolean;
  is_verified: boolean;
  created_at: string | null;
  last_login_at: string | null;
  oauth_provider: string | null;
  avatar_url: string | null;
  plan: string | null;
  // Опциональные: отдаёт только list-эндпоинт /users (не /users/{id})
  plan_expires_at?: string | null;
  /** 'monthly' | 'yearly' | 'invite' — как подписка появилась */
  plan_period?: string | null;
  /** Подписка выдана по пригласительной ссылке, не куплена */
  is_invite?: boolean;
  /** Заметка админа с инвайта — обычно имя человека, которому он выдан */
  invite_note?: string | null;
  /** Подписка куплена за деньги (инвайты сюда НЕ входят) */
  is_paid?: boolean;
  /** В списке — визиты за период (разрыв 30 мин); на странице юзера — вкладки. */
  sessions_count: number;
  events_count: number;
  last_active_ts: string | null;
  /** Суммарное время визитов за период, сек (только в списке). */
  time_sec?: number;
  /** Последняя неактивная подписка за деньги — у тех, кто сейчас без подписки. */
  last_paid_sub?: { tier: string; status: string; expires_at: string | null } | null;
}

export async function listAdminUsers(opts: AdminRange & SegmentParams & {
  sort?: string;
  search?: string;
  /** all / paid / paid_basic / paid_pro / invite / free / churned / pending / admin */
  filter?: string;
}): Promise<{
  period_days: number;
  total_count: number;
  /** Купившие за деньги — БЕЗ инвайтов */
  paid_count: number;
  /** Получившие подписку по пригласительной ссылке */
  invite_count: number;
  /** Сколько людей в каждом фильтре — по всей базе, без поиска. */
  counts?: Record<string, number>;
  users: AdminUser[];
}> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  if (opts.sort) params.set('sort', opts.sort);
  if (opts.search) params.set('search', opts.search);
  if (opts.filter && opts.filter !== 'all') params.set('filter', opts.filter);
  segmentParams(params, opts);
  const response = await apiFetch(`${API_BASE}/api/analytics/users?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch users');
  }
  return response.json();
}

// ═══════════════════════════════════════════════════════════════════
// Admin: Guests panel
// Гость — браузер, с которого ни разу не входили в аккаунт (visitor_id в
// localStorage, живёт год). Залогинившийся визитор из выдачи исключён: он
// уже в «Пользователях», двоиться не должен.
// ═══════════════════════════════════════════════════════════════════

/** Сегмент по индикаторам — общий для списка гостей, списка пользователей
 *  и сводки: один и тот же отбор должен давать сходящиеся цифры везде. */
export interface SegmentParams {
  /** Пути индикаторов, которые человек смотрел. */
  seen?: string[];
  /** Пути, которые он НЕ смотрел за период. */
  notSeen?: string[];
  /** all — смотрел каждый из seen, any — хотя бы один. */
  seenMode?: 'all' | 'any';
}

function segmentParams(params: URLSearchParams, s: SegmentParams) {
  if (s.seen?.length) params.set('seen', s.seen.join(','));
  if (s.notSeen?.length) params.set('not_seen', s.notSeen.join(','));
  if (s.seenMode === 'any') params.set('seen_mode', 'any');
}

export interface SegmentReport {
  date_from: string;
  date_to: string;
  seen: string[];
  not_seen: string[];
  seen_mode: 'all' | 'any';
  /** Люди: аккаунт, иначе браузер, иначе вкладка (для данных до 11.09.2026). */
  people: number;
  registered: number;
  guests: number;
  paying: number;
  /** Охват каждого индикатора ВНУТРИ сегмента. */
  indicators: { path: string; name: string; people: number; registered: number }[];
  /** Полный список индикаторов для интерфейса — чтобы фронт не хардкодил пути. */
  all_indicators: { path: string; name: string }[];
}

export async function getSegment(opts: AdminRange & SegmentParams): Promise<SegmentReport> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  segmentParams(params, opts);
  const response = await apiFetch(`${API_BASE}/api/analytics/segment?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch segment');
  }
  return response.json();
}

/** Человек за период: аккаунт, иначе браузер, иначе вкладка (старые данные). */
/** Аудитория по дням за всю доступную историю. */
export interface AudienceReport {
  since: string | null;
  days: {
    date: string;
    people: number;
    /** Впервые на сайте — считается по всей истории, а не по периоду. */
    newcomers: number;
    returning: number;
    with_account: number;
    registrations: number;
  }[];
  sources: { source: string; people: number }[];
  totals: { people: number; registrations: number };
}

export async function getAudience(): Promise<AudienceReport> {
  const response = await apiFetch(`${API_BASE}/api/analytics/audience`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch audience');
  }
  return response.json();
}

/** Что смотрят: сводка по разделам, динамика и пересечения аудиторий. */
export interface BehaviorReport {
  date_from: string;
  date_to: string;
  indicators: { path: string; name: string; people: number; registered: number; views: number }[];
  /** По дню на объект: { date, '/oi': 120, '/heatmap': 80, ... } */
  by_day: Record<string, string | number>[];
  /** Сколько людей смотрят и a, и b; при a === b — вся аудитория раздела. */
  overlap: { a: string; b: string; people: number }[];
  /** Сколько людей смотрят ровно n разделов. */
  breadth: { n: number; people: number }[];
}

/** Страница одного раздела. Глубина у разделов разная, поэтому inside — союз. */
export type IndicatorInside =
  | { kind: 'none' }
  | { kind: 'assets'; assets: { secid: string; name: string; people: number; views: number }[] }
  | { kind: 'funds_money';
      categories: { key: string; people: number; views: number }[];
      views: { key: string; people: number }[];
      funds: { ticker: string; people: number; name?: string; uk_id?: string | number | null }[];
      shown?: { ticker: string; people: number; name?: string; uk_id?: string | number | null }[];
      actions?: { key: string; people: number; count: number }[] }
  | { kind: 'fund_trades';
      tabs: { key: string; people: number; views: number }[];
      assets: { name: string; people: number }[];
      funds: { ticker: string; people: number; name?: string; uk_id?: string | number | null }[] }
  | { kind: 'terminal';
      panel_types: { key: string; people: number; panels: number }[];
      with_layout: number; avg_panels: number; avg_sheets: number; max_panels: number };

export interface IndicatorReport {
  path: string;
  name: string;
  date_from: string;
  date_to: string;
  people: number;
  registered: number;
  views: number;
  trend: { date: string; people: number }[];
  prev: { path: string; name: string; people: number }[];
  next: { path: string; name: string; people: number }[];
  inside: IndicatorInside;
  top_people: { ident: string; user_id: number | null; days: number; views: number; last_day: string; name: string | null }[];
}

/** Ключ настройки и сколько разных людей её хоть раз выбрали. */
export interface FeaturePick { key: string; people: number }
export interface FeatureFund { ticker: string; people: number; name?: string; uk_id?: string | number | null }

/** Фонды и терминал изнутри — всё в людях, не в снимках. */
export interface FeaturesReport {
  date_from: string;
  date_to: string;
  /** Вкладка «Скринер сигналов» на /oi; события пишутся с 12.10.2026. */
  screener: {
    people: number; prev_people: number;
    /** Всего людей на «Открытых позициях» — из них дошли до скринера people. */
    oi_people: number;
    /** Упёрлись в пейволл (гость / бесплатный тариф). */
    locked: number;
    only_fav: number;
    clgroups: FeaturePick[]; horizons: FeaturePick[]; groups: FeaturePick[];
    picked: number; faved: number; alerted: number; alerts: number;
    picks: { key: string; name: string; people: number; count: number }[];
  };
  funds_money: {
    people: number; prev_people: number; tracked: number;
    categories: FeaturePick[]; views: FeaturePick[]; periods: FeaturePick[]; timeframes: FeaturePick[];
    /** Сколько людей сами сузили набор фондов на графике. */
    narrowed: number;
    funds: FeatureFund[];
    /** Фонды, которые были на графике (в т.ч. при просмотре всей категории); с 13.11.2026. */
    shown: FeatureFund[];
    /** Действия на странице: ключ действия → людей и раз. */
    actions: { key: string; people: number; count: number }[];
    /** Поштучные вкл/выкл фондов: on — сколько раз включали, off — выключали. */
    toggled: (FeatureFund & { on: number; off: number })[];
    /** Какие замки тарифа видели на странице (featureName окна). */
    paywalls: FeaturePick[];
  };
  fund_trades: {
    people: number; prev_people: number; tracked: number;
    tabs: FeaturePick[]; assets: FeaturePick[]; modes: FeaturePick[]; periods: FeaturePick[];
    portfolio_modes: FeaturePick[];
    opened: FeatureFund[];
  };
  terminal: {
    people: number; prev_people: number; tracked: number;
    with_panels: number; avg_panels: number; max_panels: number;
    windows: FeaturePick[]; sheets: FeaturePick[];
    types: { key: string; people: number; panels: number }[];
    added: { key: string; people: number; count: number }[];
    themes: FeaturePick[];
    assets: { key: string; name: string; people: number }[];
  };
}

export async function getFeatures(opts: AdminRange & { segment?: string; device?: string }): Promise<FeaturesReport> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  if (opts.segment) params.set('segment', opts.segment);
  if (opts.device) params.set('device', opts.device);
  const response = await apiFetch(`${API_BASE}/api/analytics/features?${params}`, undefined, ADMIN_REPORT_TIMEOUT_MS);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch features');
  }
  return response.json();
}

export async function getIndicator(path: string, opts: AdminRange & {
  segment?: string; device?: string;
}): Promise<IndicatorReport> {
  const params = new URLSearchParams();
  params.set('path', path);
  rangeParams(params, opts);
  if (opts.segment && opts.segment !== 'all') params.set('segment', opts.segment);
  if (opts.device && opts.device !== 'all') params.set('device', opts.device);
  const response = await apiFetch(`${API_BASE}/api/analytics/indicator?${params}`);
  if (!response.ok) {
    if (response.status === 404) throw new Error(t('Такого раздела нет'));
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch indicator');
  }
  return response.json();
}

export async function getBehavior(opts: AdminRange & {
  segment?: string; device?: string;
}): Promise<BehaviorReport> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  if (opts.segment && opts.segment !== 'all') params.set('segment', opts.segment);
  if (opts.device && opts.device !== 'all') params.set('device', opts.device);
  const response = await apiFetch(`${API_BASE}/api/analytics/behavior?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch behavior');
  }
  return response.json();
}

export interface AdminPerson {
  ident: string;
  user_id: number | null;
  name: string | null;
  email: string | null;
  role: string | null;
  /** guest — без аккаунта; reg — с аккаунтом; invite — подарочная подписка; paid — платит. */
  kind: 'guest' | 'reg' | 'invite' | 'paid';
  plan: string | null;
  plan_period: string | null;
  plan_expires_at: string | null;
  days: number;
  visits: number;
  views: number;
  last_day: string;
  device: string;
  paths: string[];
  assets: string[];
  alerts: number;
  tg: boolean;
}

export interface PeopleReport {
  date_from: string;
  date_to: string;
  prev_date_from: string;
  prev_date_to: string;
  /** Столько же людей было за предыдущий такой же период — для сравнения. */
  prev_people: number;
  /** С какой страницы человек начал: для прямых заходов это единственный
   *  способ понять, что именно им было нужно. */
  entry_pages: { path: string; name: string; people: number }[];
  sources: { source: string; people: number }[];
  limit: number;
  /** Сколько людей под текущим отбором (до потолка выдачи). */
  matched: number;
  /** Счётчики по периоду без kind и без отбора по индикаторам — подписи кнопок. */
  counts: {
    people: number; guests: number; registered: number; loyal: number;
    loyal_guests: number; paid: number; alerts: number; tg: number;
    visits: number; views: number;
  };
  indicators: { path: string; name: string; people: number; registered: number }[];
  all_indicators: { path: string; name: string }[];
  people: AdminPerson[];
}

export async function listPeople(opts: AdminRange & SegmentParams & {
  segment?: string;
  device?: string;
  /** all / guest / reg / loyal / paid / alerts */
  kind?: string;
  /** days / visits / views / last */
  sort?: string;
}): Promise<PeopleReport> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  segmentParams(params, opts);
  if (opts.segment && opts.segment !== 'all') params.set('segment', opts.segment);
  if (opts.device && opts.device !== 'all') params.set('device', opts.device);
  if (opts.kind && opts.kind !== 'all') params.set('kind', opts.kind);
  if (opts.sort) params.set('sort', opts.sort);
  const response = await apiFetch(`${API_BASE}/api/analytics/people?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch people');
  }
  return response.json();
}

export interface RevenueReport {
  payers: number; payments: number; rub: number;
  payers_30: number; rub_30: number;
  active_paid: number; registered: number;
  futoi_users: number;
  by_month: { month: string; payers: number; rub: number }[];
  mix: { tier: string; period: string; n: number; rub: number }[];
  repeat: { payments: number; users: number }[];
}

export async function getRevenue(): Promise<RevenueReport> {
  const response = await apiFetch(`${API_BASE}/api/analytics/revenue`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch revenue');
  }
  return response.json();
}

export interface AdminGuest {
  visitor_id: string;
  /** В скольких разных днях заходил — мера повторных заходов. */
  days: number;
  sessions: number;
  pageviews: number;
  events: number;
  first_seen: string;
  last_seen: string;
  device: string;
  /** Хост реферера первого визита; null — прямой заход или до фазы источников. */
  source: string | null;
  pricing_views: number;
  assets: string[];
  pages: string[];
}

export async function listAdminGuests(opts: AdminRange & SegmentParams & {
  /** days / sessions / pageviews / last_seen / first_seen */
  sort?: string;
  /** Только те, кто заходил в N и более разных дней. */
  minDays?: number;
  device?: string;
}): Promise<{
  since: string;
  date_from: string;
  date_to: string;
  /** Потолок выдачи на бэке — показываем «показано X из Y», когда упёрлись. */
  limit: number;
  /** Счётчики по всему периоду, не зависят от minDays. */
  counts: { all: number; d2: number; d4: number; d7: number; matched: number };
  guests: AdminGuest[];
}> {
  const params = new URLSearchParams();
  rangeParams(params, opts);
  if (opts.sort) params.set('sort', opts.sort);
  if (opts.minDays && opts.minDays > 1) params.set('min_days', String(opts.minDays));
  if (opts.device && opts.device !== 'all') params.set('device', opts.device);
  segmentParams(params, opts);
  const response = await apiFetch(`${API_BASE}/api/analytics/guests?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch guests');
  }
  return response.json();
}

export interface UserSubscription {
  id: number;
  tier: string;
  period: string;
  plan_id: string;
  amount: number;
  currency: string;
  status: string;
  started_at: string | null;
  expires_at: string | null;
  cancelled_at: string | null;
  created_at: string | null;
}

export interface UserTimelineEvent {
  event_type: string;
  event_path: string | null;
  payload: Record<string, unknown> | null;
  server_ts: string;
  country: string | null;
  device: string | null;
  session_id: string;
}

/** Активность одного человека — считается общим кодом для гостя и
 *  зарегистрированного (`_activity_detail` на бэке), поэтому тип один. */
export interface ActivityDetail {
  summary: {
    period_days: number;
    events: number;
    sessions: number;
    first_active_ts: string | null;
    last_active_ts: string | null;
    avg_session_sec: number;
    total_time_sec: number;
    /** В скольких разных днях (по Москве) был на сайте за период. */
    active_days: number;
  };
  timeline: UserTimelineEvent[];
  top_pages: { path: string; views: number; days: number }[];
  top_instruments: { secid: string; name: string | null; selects: number }[];
  /** Какие активы открывал: asset_view ловит и пикер, и переход по ссылке. */
  top_assets: { secid: string; name: string | null; views: number; last_ts: string | null }[];
  top_exports: { indicator: string; count: number }[];
  devices: { device: string; sessions: number }[];
  countries: { country: string; sessions: number }[];
  /** Активы показаны за всё время: за выбранный период их не было. */
  assets_all_time?: boolean;
}

export interface UserDetailResponse extends ActivityDetail {
  user: AdminUser & {
    last_login_ip?: string | null;
    oauth_id?: string | null;
    updated_at?: string | null;
    last_seen_at?: string | null;
  };
  subscriptions: UserSubscription[];
}

export interface GuestDetailResponse extends ActivityDetail {
  guest: {
    visitor_id: string;
    first_seen_at: string | null;
    last_seen_at: string | null;
    events_total: number;
    device: string | null;
    country: string | null;
    source: string | null;
    utm_source: string | null;
    utm_campaign: string | null;
  };
}

export async function getAdminUserDetail(userId: number, days: number = 30): Promise<UserDetailResponse> {
  const response = await apiFetch(`${API_BASE}/api/analytics/users/${userId}?days=${days}`);
  if (!response.ok) {
    if (response.status === 404) throw new Error(t('Пользователь не найден'));
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch user detail');
  }
  return response.json();
}

export async function getAdminGuestDetail(visitorId: string, days: number = 30): Promise<GuestDetailResponse> {
  const response = await apiFetch(`${API_BASE}/api/analytics/guests/${visitorId}?days=${days}`);
  if (!response.ok) {
    if (response.status === 404) throw new Error(t('Гость не найден'));
    // Браузер, с которого потом вошли в аккаунт: вся история — в карточке пользователя.
    if (response.status === 409) throw new Error(t('С этого браузера вошли в аккаунт — смотрите карточку пользователя'));
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch guest detail');
  }
  return response.json();
}

// ────────────────────────────────────────────────────────────────────────────
// CBR Flows — ОРФР Банка России (потоки участников биржевых торгов)
// ────────────────────────────────────────────────────────────────────────────

export type CbrInstrumentType = 'stocks' | 'ofz' | 'fx';

export interface CbrFlowsPeriod {
  year: number;
  label: string;          // 'I квартал', 'Апрель', ...
  kind: 'quarter' | 'month';
  end_date: string;       // ISO 'YYYY-MM-DD'
  values: Record<string, number>;  // {category: value_in_billion_rub}
}

export interface CbrFlowsResponse {
  instrument_type: CbrInstrumentType;
  instrument_label: string;
  categories: string[];   // в порядке для legend/stack (locked входят — для пикера)
  locked_categories?: string[];  // категории под замком на текущем тарифе (значения вырезаны)
  periods: CbrFlowsPeriod[];
  source: string | null;  // 'ORFR_2026-4'
  updated_at: string | null;
  unit: string;           // 'млрд руб.'
  note: string;
}

/**
 * Потоки участников биржевых торгов по данным ЦБ (ОРФР).
 * type: 'stocks' (акции) | 'ofz' (ОФЗ) | 'fx' (валюты)
 */
export async function getCbrFlows(type: CbrInstrumentType): Promise<CbrFlowsResponse> {
  const response = await apiFetch(`${API_BASE}/api/cbr-flows?type=${type}`);
  if (!response.ok) {
    if (response.status === 404) throw new Error(t('Данные ЦБ ещё не загружены'));
    throw new Error(t('Не удалось получить данные'));
  }
  return response.json();
}

// ════════════════════════════════════════════════════════════════════════════
// Репо в акциях — экспериментальная вкладка (гипотеза «репо ≈ шорты»)
// ════════════════════════════════════════════════════════════════════════════

export interface RepoVolumePoint {
  date: string;   // ISO YYYY-MM-DD
  close: number;  // спот-закрытие, ₽
  repo: number;   // дневной объём РЕПО с ЦК, ₽ (0 = сделок не было)
  rate: number | null;    // ставка стакана EQRP, % годовых (null = сделок не было)
  rusfar: number | null;  // RUSFAR — бенчмарк цены денег, % годовых
}

export interface RepoVolumeResponse {
  ticker: string;
  name: string;
  data: RepoVolumePoint[];
  updated_at: string | null;
  /** false — по бумаге за всю историю нет ни одной сделки репо с ЦК. */
  has_repo: boolean;
}

/** Объём репо + спот по одной бумаге из тестового списка. Первая загрузка
 *  тикера медленная (бэкенд тянет историю с ISS), дальше — из кэша. */
export async function getRepoVolume(ticker: string): Promise<RepoVolumeResponse> {
  const response = await apiFetch(`${API_BASE}/api/repo/history?ticker=${ticker}`);
  if (!response.ok) {
    if (response.status === 502) throw new Error(t('ISS MOEX недоступен, попробуйте позже'));
    throw new Error(t('Не удалось получить данные'));
  }
  return response.json();
}

// ════════════════════════════════════════════════════════════════════════════
// API Keys (Pro tier) — personal programmatic access tokens
// ════════════════════════════════════════════════════════════════════════════

export interface ApiKeyInfo {
    id: number;
    name: string | null;
    key_prefix: string;
    mode: 'live' | 'test';
    created_at: string;
    last_used_at: string | null;
    is_revoked: boolean;
}

export interface ApiKeyCreated extends ApiKeyInfo {
    plain_key: string;  // показывается ОДИН раз
}

export async function listApiKeys(): Promise<ApiKeyInfo[]> {
    const resp = await apiFetch(`${API_BASE}/api/keys`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error('Failed to list API keys');
    return resp.json();
}

export async function createApiKey(
    name?: string,
    mode: 'live' | 'test' = 'live',
): Promise<ApiKeyCreated> {
    const resp = await apiFetch(`${API_BASE}/api/keys`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: name || null, mode }),
    });
    if (resp.status === 403) {
        const data = await resp.json().catch(() => ({}));
        // Прокидываем backend-сообщение если есть, иначе generic.
        throw new Error(
            data?.error?.message
            || data?.detail
            || t('Доступно на тарифе Pro'),
        );
    }
    if (resp.status === 400) {
        const data = await resp.json().catch(() => ({}));
        throw new Error(data?.error?.message || data?.detail || t('Не удалось создать ключ'));
    }
    if (!resp.ok) throw new Error(t('Не удалось создать ключ'));
    return resp.json();
}

export async function revokeApiKey(id: number): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/keys/${id}`, { method: 'DELETE' });
    if (!resp.ok && resp.status !== 204) throw new Error(t('Не удалось отозвать ключ'));
}

// ─── Extension tokens (расширение для терминала Т-Инвестиций) ───────────────
export interface ExtensionTokenInfo {
    id: number;
    name: string | null;
    token_prefix: string;
    created_at: string;
    last_used_at: string | null;
}
export interface ExtensionTokenCreated {
    id: number;
    token: string;        // показывается ОДИН раз
    token_prefix: string;
}
export async function listExtensionTokens(): Promise<ExtensionTokenInfo[]> {
    const resp = await apiFetch(`${API_BASE}/api/extension/token`);
    if (!resp.ok) throw new Error(t('Не удалось загрузить токены'));
    return resp.json();
}
export async function createExtensionToken(): Promise<ExtensionTokenCreated> {
    const resp = await apiFetch(`${API_BASE}/api/extension/token`, { method: 'POST' });
    if (resp.status === 403) {
        const data = await resp.json().catch(() => ({}));
        throw new Error(data?.detail || data?.error?.message || t('Токен доступен только на тарифе Pro'));
    }
    if (!resp.ok) throw new Error(t('Не удалось сгенерировать токен'));
    return resp.json();
}
export async function revokeExtensionToken(id: number): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/extension/token/${id}`, { method: 'DELETE' });
    if (!resp.ok && resp.status !== 204) throw new Error(t('Не удалось отозвать токен'));
}

export interface ExtensionExchange {
    access_token: string;
    token_type: string;
    expires_in: number;
    role: string;
}
/** Обмен ext-токена на короткий JWT (для embed внутри расширения).
 *  Публичный эндпоинт — без apiFetch (валидирует токен сам). */
export async function exchangeExtensionToken(token: string): Promise<ExtensionExchange> {
    const resp = await fetch(`${API_BASE}/api/extension/exchange`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ token }),
    });
    if (!resp.ok) {
        const data = await resp.json().catch(() => ({}));
        // Пробрасываем HTTP-статус, чтобы embed отличил 403 (подписка кончилась)
        // от 401 (нет/невалиден/отозван токен) и показал правильный экран.
        const err = new Error(
            data?.detail || (resp.status === 403 ? t('Токен требует активную подписку PRO') : t('Недействительный токен')),
        ) as Error & { status?: number };
        err.status = resp.status;
        throw err;
    }
    return resp.json();
}

export interface ApiKeyUsageStats {
    days: number;
    total: number;
    by_day: { date: string; count: number }[];
}

export async function getApiKeyUsage(days = 30): Promise<ApiKeyUsageStats> {
    const resp = await apiFetch(`${API_BASE}/api/keys/usage?days=${days}`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить статистику'));
    return resp.json();
}

// ════════════════════════════════════════════════════════════════════════════
// Fund Trades — отслеживание покупок/продаж в БПИФах (Pro tier)
// ════════════════════════════════════════════════════════════════════════════

export type FundTradesPeriod = '1m' | '3m' | '6m' | '1y' | '3y';

export interface FundReturns {
    m1: number | null;
    m3: number | null;
    m6: number | null;
    y1: number | null;
    /** Накопленная доходность за 3 года — считает только /fund-trades/portfolio. */
    y3?: number | null;
    all?: number | null;  // доходность за всё время (с первого дня данных) — есть всегда, даже у молодых фондов
}

export interface FundTopHolding {
    name: string;
    isin?: string | null;
    weight: number;
}

export interface FundWithHistory {
    fund_id: number;
    ticker: string;
    name: string;
    uk: string | null;
    category: string;
    subcategory: string | null;
    /** Порядок подкатегории из БД — тот же, по которому группы идут в «Деньгах в фондах». */
    subcategory_order?: number | null;
    last_snapshot_date: string | null;
    snapshot_count: number;
    holdings_count: number;
    snapshots_count?: number; // backward compat
    uk_id?: number | string | null;
    nav_rub: number | null;
    returns: FundReturns;
    top_holdings: FundTopHolding[];
    has_distributions?: boolean; // фонд платит доход → returns = полная доходность (с выплатами)
}

export interface FundTradesHolding {
    asset_name: string;
    isin: string | null;
    weight: number | null;
    positions: number | null;
    amount_rub: number | null;
}

export type FundTradeChangeType = 'new' | 'sold_out' | 'accumulated' | 'reduced' | 'unchanged';

export interface FundTradeDiff {
    asset_name: string;
    isin?: string | null;
    change_type: FundTradeChangeType;
    delta_weight: number | null;
    current_weight: number | null;
    previous_weight: number | null;
    current_positions: number | null;
    previous_positions: number | null;
    // Изменение позиции в рублях (та же величина, что total_delta_amount в
    // «Сделках» Общего портфеля). null — если у снапшота нет объёмов.
    delta_amount_rub?: number | null;
    current_amount_rub?: number | null;
    previous_amount_rub?: number | null;
}

export interface FundPerformancePoint {
    date: string;
    pay: number;
    nav?: number | null; // СЧА (AUM) на дату — заполняется в /api/funds/detail
}

export interface FundPerformance {
    timeline: FundPerformancePoint[];
    returns: FundReturns;
}

export interface FundTradesDetail {
    // Границы произвольного диапазона (нормализованы к первому числу месяца);
    // null = период задан пресетом. available_months — месяц-энды снапшотов
    // этого фонда (календарь диапазона в карточке). Оба поля есть только у
    // /fund-trades/fund/{ticker}; у /funds/detail их нет.
    range_from?: string | null;
    range_to?: string | null;
    available_months?: string[];
    fund: {
        fund_id: number;
        ticker: string;
        name: string;
        category: string;
        subcategory: string | null;
        nav_rub?: number | null; // СЧА (AUM) — заполняется в /api/funds/detail
    };
    period: FundTradesPeriod;
    current_snapshot_date: string | null;
    previous_snapshot_date: string | null;
    current_holdings: FundTradesHolding[];
    diff: FundTradeDiff[];
    summary: {
        new: number;
        sold_out: number;
        accumulated: number;
        reduced: number;
    };
    performance?: FundPerformance;
    has_distributions?: boolean; // фонд платит доход → returns = полная доходность
}

export interface FundTradesMover {
    akey: string;
    asset_name: string;
    total_delta_weight: number;
    total_delta_amount: number;
    funds_buying: number;
    funds_selling: number;
}

export interface FundTradesMovers {
    period: FundTradesPeriod;
    category: string | null;
    as_of: string | null;
    // resolved_month — фактический месяц консенсуса (выбранный as_of или последний
    // доступный для набора). funds_in_month — сколько выбранных фондов реально имеют
    // снапшот этого месяца (0 → данных за месяц нет, показываем явное сообщение).
    resolved_month: string | null;
    funds_in_month: number;
    manager: string | null;
    sort: 'weight' | 'amount';
    /** Границы произвольного диапазона (первое число месяца) — null, если период задан пресетом. */
    range_from?: string | null;
    range_to?: string | null;
    available_months: string[];
    /** Дата-отсечка свежести (Free/гость): месяцы с датой > cutoff заблокированы. null = без задержки. */
    snapshot_cutoff?: string | null;
    top_accumulated: FundTradesMover[];
    top_reduced: FundTradesMover[];
}

// ─── Общий портфель (агрегированный состав всех выбранных фондов акций) ───

export interface FundPortfolioHolding {
    akey: string;
    asset_name: string;
    isin: string | null;
    /** Суммарная рублёвая стоимость позиции по всем выбранным фондам. */
    value_rub: number;
    /** Доля в общем портфеле по деньгам (value-weighted, суммируется к 100). */
    weight_rub: number;
    /** Средняя доля по выбранным фондам (equal-weight, отсутствие = 0%). */
    weight_avg: number;
    /** Сколько выбранных фондов держат бумагу. */
    funds_holding: number;
}

export interface FundPortfolioFund {
    ticker: string;
    name: string;
    uk: string | null;
    uk_id: number | string | null;
    nav_rub: number | null;
    snapshot_date: string | null;
}

export interface FundPortfolio {
    /** Фонды в срезе: только те, чей состав опубликован за месяц среза. */
    num_funds: number;
    /** Сколько фондов набора вообще имеют данные (включая не отчитавшихся за месяц). */
    funds_total?: number;
    num_assets: number;
    /** Суммарная стоимость акций в портфеле (Σ рублёвых позиций). */
    total_value_rub: number;
    /** Суммарная полная СЧА выбранных фондов (включая кэш/прочее). */
    total_nav_rub: number;
    /** nav-взвешенная доходность набора по периодам. */
    returns: FundReturns;
    /** Дата последней цены пая самого отстающего из фондов портфеля (ISO) —
     *  на неё честна взвешенная доходность. */
    returns_as_of?: string | null;
    /** Выбранный месяц-срез (echo параметра as_of), null = последний. */
    as_of?: string | null;
    /** Фактический месяц среза набора (max snapshot выбранных фондов <= bound). */
    resolved_month?: string | null;
    /** Календарные месяцы с данными (для month-picker), ISO, DESC. */
    available_months?: string[];
    /** Дата-отсечка свежести (Free/гость): null = без задержки. */
    snapshot_cutoff?: string | null;
    funds: FundPortfolioFund[];
    /** Фонды, не опубликовавшие состав за месяц среза — в портфель не включены. */
    excluded_funds?: FundPortfolioFund[];
    holdings: FundPortfolioHolding[];
}

export async function getFundPortfolio(
    // `funds` — comma-separated ТИКЕРЫ фондов (фронт резолвит выбранные УК в тикеры).
    //   Приоритет над manager. Пусто = все фонды акций из whitelist.
    // `manager` — comma-separated uk_id (на случай API-клиента; фронт шлёт funds).
    // `as_of` — YYYY-MM-DD целевой месяц-срез (пусто = последний).
    opts: { funds?: string; manager?: string; as_of?: string } = {},
): Promise<FundPortfolio> {
    const { funds, manager, as_of } = opts;
    const params = new URLSearchParams();
    if (funds) params.set('funds', funds);
    if (manager) params.set('manager', manager);
    if (as_of) params.set('as_of', as_of);
    const qs = params.toString();
    const resp = await apiFetch(`${API_BASE}/api/fund-trades/portfolio${qs ? `?${qs}` : ''}`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить общий портфель'));
    return resp.json();
}

export async function listFundsWithHistory(): Promise<{ funds: FundWithHistory[]; count: number }> {
    const resp = await apiFetch(`${API_BASE}/api/fund-trades/funds`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить фонды'));
    return resp.json();
}

export async function getFundTradesDetail(
    ticker: string,
    period: FundTradesPeriod = '1m',
    // `from`/`to` — произвольный диапазон месяцев (база → цель). Задаются ТОЛЬКО
    // парой и отменяют period: бэкенд сравнивает снапшот месяца from со снапшотом to.
    opts: { from?: string; to?: string } = {},
): Promise<FundTradesDetail> {
    const params = new URLSearchParams({ period });
    if (opts.from && opts.to) {
        params.set('from', opts.from);
        params.set('to', opts.to);
    }
    const resp = await apiFetch(
        `${API_BASE}/api/fund-trades/fund/${encodeURIComponent(ticker)}?${params}`,
    );
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (resp.status === 404) throw new Error(t('Фонд {{ticker}} не найден', { ticker }));
    if (!resp.ok) throw new Error(t('Не удалось загрузить детали фонда'));
    return resp.json();
}

export async function getFundTradesMovers(
    period: FundTradesPeriod = '1m',
    // `funds` — comma-separated ТИКЕРЫ конкретных фондов (напр. "TMOS,SBMX").
    //   Приоритет над manager на бэкенде. Пусто = все фонды.
    // `managers` — comma-separated uk_id (мультиселект УК), напр. "34,5,3597".
    // `manager` оставлен для обратной совместимости (single uk_id / имя). Пусто = все УК.
    // `from`/`to` — произвольный диапазон месяцев (база → цель). Задаются ТОЛЬКО парой
    //   и отменяют period/asOf: бэкенд сравнивает снапшот месяца from со снапшотом to.
    // `scope` — какой раздел спрашивает: 'movers' (вкладка «Сделки фондов») или
    //   'portfolio' (панель сделок на вкладке «Общий портфель»). Задержку свежести
    //   по-прежнему считает бэкенд по матрице — scope лишь выбирает, КАКОЙ ключ
    //   матрицы читать (у портфеля он свой и нулевой, см. features.py).
    opts: { asOf?: string; from?: string; to?: string; funds?: string; manager?: string; managers?: string; sort?: 'weight' | 'amount'; limit?: number; scope?: 'movers' | 'portfolio' } = {},
): Promise<FundTradesMovers> {
    const { asOf, from, to, funds, manager, managers, sort = 'weight', limit = 20, scope } = opts;
    const params = new URLSearchParams({ period, sort, limit: String(limit) });
    if (scope) params.set('scope', scope);
    if (from && to) {
        params.set('from', from);
        params.set('to', to);
    } else if (asOf) params.set('as_of', asOf);
    // Бэкенд: `funds` (тикеры фондов) имеет приоритет над `manager` (comma-sep uk_id).
    if (funds) params.set('funds', funds);
    const managerParam = managers ?? manager;
    if (managerParam) params.set('manager', managerParam);
    const resp = await apiFetch(`${API_BASE}/api/fund-trades/movers?${params}`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить топ движений'));
    return resp.json();
}

// ─── Snapshot review API ────────────────────────────────────────

export interface FundSnapshotItem {
    snapshot_date: string;
    asset_count: number;
    locked?: boolean;   // Free/гость: свежий срез — под замком (по подписке)
}

export interface FundSnapshotsList {
    ticker: string;
    fund_name: string;
    snapshots: FundSnapshotItem[];
}

export interface FundHoldingRow {
    asset_name: string;
    isin: string | null;
    positions: number | null;
    amount_rub: number | null;
    weight: number | null;
}

export interface FundDiffRow {
    asset_name: string;
    isin: string | null;
    curr_positions: number | null;
    prev_positions: number | null;
    curr_amount_rub: number | null;
    prev_amount_rub: number | null;
    curr_weight: number | null;
    prev_weight: number | null;
    delta_positions: number | null;
    delta_amount_rub: number | null;
}

export interface FundSnapshotReview {
    fund: { ticker: string; name: string; category: string | null };
    current_snapshot_date: string;
    previous_snapshot_date: string | null;
    // Free/гость: свежий срез (> cutoff) заблокирован — бэк вернул маркер БЕЗ холдингов.
    locked?: boolean;
    latest_snapshot_date?: string | null;   // реальная свежая дата (для метки «по подписке»)
    required_tier?: string;
    current_holdings: FundHoldingRow[];
    added: FundDiffRow[];
    reduced: FundDiffRow[];
    new: FundDiffRow[];
    sold_out: FundDiffRow[];
    totals: {
        current_assets: number;
        previous_assets: number;
        total_added_rub: number;
        total_reduced_rub: number;
        total_new_rub: number;
        total_sold_out_rub: number;
    } | null;
}

export async function getFundSnapshots(ticker: string): Promise<FundSnapshotsList> {
    const resp = await apiFetch(
        `${API_BASE}/api/fund-trades/snapshots/${encodeURIComponent(ticker)}`,
    );
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (resp.status === 404) throw new Error(t('Фонд {{ticker}} не найден', { ticker }));
    if (!resp.ok) throw new Error(t('Не удалось загрузить список снапшотов'));
    return resp.json();
}

export async function getFundSnapshotReview(
    ticker: string,
    date?: string,
): Promise<FundSnapshotReview> {
    const params = date ? `?date=${date}` : '';
    const resp = await apiFetch(
        `${API_BASE}/api/fund-trades/snapshot/${encodeURIComponent(ticker)}${params}`,
    );
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (resp.status === 404) throw new Error(t('Снапшот не найден'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить обзор снапшота'));
    return resp.json();
}

// ─── Asset history (drill-down) ─────────────────────────────

export interface AssetHistoryPoint {
    snapshot_date: string;
    positions: number | null;
    amount_rub: number | null;
    weight: number | null;
    price_rub: number | null;
    delta_positions: number | null;
    delta_amount_rub: number | null;
}

export interface AssetHistory {
    fund: { ticker: string; name: string };
    asset_name: string;
    isin: string | null;
    snapshots_count: number;
    first_seen: string;
    last_seen: string;
    timeline: AssetHistoryPoint[];
}

export async function getAssetHistory(
    ticker: string,
    opts: { assetName?: string; isin?: string },
): Promise<AssetHistory> {
    const params = new URLSearchParams();
    if (opts.isin) params.set('isin', opts.isin);
    else if (opts.assetName) params.set('asset_name', opts.assetName);
    else throw new Error('asset_name or isin required');

    const resp = await apiFetch(
        `${API_BASE}/api/fund-trades/asset-history/${encodeURIComponent(ticker)}?${params}`,
    );
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (resp.status === 404) throw new Error(t('История по позиции не найдена'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить историю'));
    return resp.json();
}

// ─── Asset selector + company flows ─────────────────────────

export interface FundTradeAsset {
    key: string;
    asset_name: string;
    isin: string | null;
    sec_type?: string | null;   // сырой тип ISS (common_share / ofz_bond / ...)
    category?: string | null;   // крупная корзина: share|bond|fund|currency|commodity|index|other
    funds_count: number;
    last_amount_rub: number | null;
    avg_weight_pct: number | null;
}

export interface FundTradeAssetsResponse {
    assets: FundTradeAsset[];
}

export interface CompanyFlowFund {
    ticker: string;
    fund_name: string;
    uk_id: string | number | null;
    values: (number | null)[];
}

export interface CompanyFlowsResponse {
    asset_name: string;
    isin: string | null;
    metric: string;
    funds_count: number;
    months: string[];
    funds: CompanyFlowFund[];
    total: (number | null)[];
}

export async function listFundTradeAssets(): Promise<FundTradeAssetsResponse> {
    const resp = await apiFetch(`${API_BASE}/api/fund-trades/assets`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить список бумаг'));
    return resp.json();
}

export async function getCompanyFlows(
    opts: { isin?: string; assetName?: string; metric?: 'amount' | 'weight' },
): Promise<CompanyFlowsResponse> {
    const params = new URLSearchParams();
    if (opts.isin) params.set('isin', opts.isin);
    else if (opts.assetName) params.set('asset_name', opts.assetName);
    else throw new Error('isin or asset_name required');
    if (opts.metric) params.set('metric', opts.metric);

    const resp = await apiFetch(`${API_BASE}/api/fund-trades/company-flows?${params}`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить потоки по компании'));
    return resp.json();
}

// История доли бумаги в портфелях фондов — режим «Доля» в «Потоках по компании».
// weights: УРОВНИ в % от СЧА фонда (0 = фонд отчитался без бумаги, null = нет
// полного снапшота в месяце — рвём ряд). navs: полная СЧА фонда на тот же
// снапшот — для веса «по капиталу» (Σ nav×доля / Σ nav).
export interface CompanyWeightFund {
    ticker: string;
    fund_name: string;
    uk_id: number | null;
    weights: (number | null)[];
    navs: (number | null)[];
}

export interface CompanyWeightsResponse {
    asset_name: string;
    isin: string | null;
    funds_count: number;
    months: string[];
    funds: CompanyWeightFund[];
    /** Free-float капа компании (руб) по месяцам — знаменатель режима «От
     *  капитализации». null = бумаги нет в MOEXBMI в этом месяце; все null →
     *  режим скрыт (облигация/ОФЗ/не в индексе широкого рынка). */
    ffcap?: (number | null)[];
}

export async function getCompanyWeights(
    opts: { isin?: string; assetName?: string },
): Promise<CompanyWeightsResponse> {
    const params = new URLSearchParams();
    if (opts.isin) params.set('isin', opts.isin);
    else if (opts.assetName) params.set('asset_name', opts.assetName);
    else throw new Error('isin or asset_name required');

    const resp = await apiFetch(`${API_BASE}/api/fund-trades/company-weights?${params}`);
    if (resp.status === 403) throw new Error(t('Доступно на тарифе Pro'));
    if (!resp.ok) throw new Error(t('Не удалось загрузить историю доли'));
    return resp.json();
}

// Недельные закрытия акции — фон режима «Карта сделок» в «Потоках по компании».
// 404 (не акция / нет истории в candles) пробрасываем отдельной ошибкой: фронт
// показывает empty-state, а не тост сетевой ошибки.
export interface CompanyPriceWeeklyResponse {
    /** Тикер акции или ISIN облигации — тем, чем запрашивали. */
    ticker: string;
    /** 'pct' — облигация: цена в % от номинала, а не в ₽ за штуку. */
    unit?: 'pct';
    /** ISO-даты понедельников недель, ASC. */
    weeks: string[];
    /** Закрытие недели (последняя дневная свеча), выровнено с weeks. */
    closes: number[];
    /** "YYYY-MM" месяцы, по которым есть оборот торгов, ASC. */
    turnover_months?: string[];
    /** Медианный дневной оборот (₽) за скользящее окно «месяц + два
     *  предыдущих», ТОЛЬКО будние сессии, выровнено с turnover_months —
     *  знаменатель режима «Навес» (дней на выход из позиции). Окно
     *  трёхмесячное, потому что месячная медиана шумит на порядок сильнее
     *  числителя; выходные торги МосБиржи исключены, ПИФы в них не участвуют.
     *  См. price_weekly. */
    med_turnover?: number[];
}

/** ref — тикер акции; у облигаций и ОФЗ тикера нет, они идут по ISIN (byIsin). */
export async function getCompanyPriceWeekly(ref: string, byIsin = false): Promise<CompanyPriceWeeklyResponse> {
    const resp = await apiFetch(`${API_BASE}/api/fund-trades/price-weekly?${byIsin ? 'isin' : 'ticker'}=${encodeURIComponent(ref)}`);
    if (resp.status === 404) throw new Error('NO_PRICE_HISTORY');
    if (!resp.ok) throw new Error(t('Не удалось загрузить историю цены'));
    return resp.json();
}

// ════════════════════════════════════════════════════════════════════════════
// Telegram alert-bot (привязка + алерты). Бэкенд: /api/alerts/*
// ════════════════════════════════════════════════════════════════════════════
export interface TelegramLinkInfo { deep_link: string; token: string; expires_at: string; }
export interface TelegramStatusInfo { linked: boolean; username: string | null; }
export interface AlertInfo {
    id: number; indicator: string; asset: string; asset_name: string | null;
    metric: string; clgroup: string | null; op: string; threshold: number;
    mode: string; status: string; timeframe?: string;
    // source — разделитель кабинета ('oi'|'funds'); sector — instruments.group
    // джойном по asset (null если инструмент не найден); fires_count — число
    // срабатываний за всю жизнь алерта (COUNT по alert_fires).
    source: string; sector: string | null; fires_count: number;
    // Каналы доставки ('telegram'|'site'|'email'). Старый бэк мог не отдавать →
    // опционально (фронт трактует пусто как ['telegram']).
    channels?: string[];
    last_fired_at: string | null; created_at: string | null;
    // Фонд-алерты: заморожённый набор fund_id'ов через запятую (asset='custom').
    // null для asset='all'/<категория> (динамический набор). Опционально — старый
    // бэк может не отдавать поле. Метка выбора для кабинета — в asset_name.
    fund_ids?: string | null;
}
// Страница алертов: items + общее число (из заголовка X-Total-Count).
export interface AlertsPage { items: AlertInfo[]; total: number; }
// Одно срабатывание алерта (история).
export interface AlertFire {
    id: number; fired_at: string | null;
    value: number | null; message_text: string | null;
}
// Admin-статистика алертов (GET /api/analytics/alerts-stats).
export interface AlertsStats {
  /** Кто и когда поставил — последние 40. Поля новые, поэтому необязательные. */
  recent?: { id: number; user_id: number; user: string | null; asset: string | null; indicator: string | null;
             metric: string | null; status: string; created_at: string | null; last_fired_at: string | null; fires: number }[];
  by_user?: { user_id: number; user: string | null; alerts: number; active: number; first_at: string | null; last_at: string | null }[];
  by_day?: { date: string; created: number }[];
    period_days: number;
    created: number; deleted: number; paused: number; resumed: number;
    active_now: number; with_fires: number;
    by_source: { source: string; active: number }[];
    top_assets?: { asset: string; count: number }[];
}
export interface AlertCreatePayload {
    indicator: string; asset: string; asset_name?: string; metric: string;
    clgroup?: string | null; op: string; threshold: number;
    mode?: string; cooldown_hours?: number;
    // Таймфрейм раннего срабатывания дневного сигнала: '5m' | '1h' | '1d'
    // (по умолчанию '1d'). Внутридневные доступны только у ликвидных активов.
    timeframe?: string;
    // Фонд-алерты (indicator='funds_flow'): заморожённый набор fund_id'ов.
    // Шлём только при asset='custom' (точечный выбор фондов); для asset='all'
    // (все фонды) или asset=<категория> (вся категория) НЕ шлём — набор резолвится
    // динамически на бэке. См. контракт fund-алерта в CreateFundAlertModal.
    fund_ids?: number[];
    // Каналы доставки: ['telegram','site','email']. Не шлём → бэк берёт дефолт юзера.
    channels?: string[];
}

// Настройки доставки (GET/PUT /api/alerts/settings).
export interface NotifySettings {
    default_channels: string[];
    telegram_linked: boolean;
    email_available: boolean;
    email: string | null;
}

// Срабатывание для центра уведомлений (тост + вкладка «Мои алерты»).
export interface RecentFire {
    id: number; alert_id: number; fired_at: string | null;
    value: number | null; message_text: string | null;
    indicator: string; asset: string; asset_name: string | null; source: string;
}

export interface AlertContext {
    price: {
        value: number | null;
        ts: string | null;
        interval: number | null;
        intraday: boolean;
    };
}

export async function getTelegramStatus(): Promise<TelegramStatusInfo> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/telegram/status`);
    if (!resp.ok) throw new Error(t('Не удалось получить статус Telegram'));
    return resp.json();
}
export async function getAlertContext(
    indicator: string, asset: string, clgroup = 'FIZ',
): Promise<AlertContext> {
    const params = new URLSearchParams({ indicator, asset, clgroup });
    const resp = await apiFetch(`${API_BASE}/api/alerts/context?${params}`);
    if (!resp.ok) throw new Error(t('Не удалось получить контекст уведомления'));
    return resp.json();
}
export async function getNotifySettings(): Promise<NotifySettings> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/settings`);
    if (!resp.ok) throw new Error(t('Не удалось получить настройки доставки'));
    return resp.json();
}
export async function updateNotifySettings(default_channels: string[]): Promise<NotifySettings> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/settings`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ default_channels }),
    });
    if (!resp.ok) throw new Error(t('Не удалось сохранить настройки доставки'));
    return resp.json();
}
export async function getRecentFires(since = 0, limit = 20): Promise<RecentFire[]> {
    const params = new URLSearchParams({ since: String(since), limit: String(limit) });
    const resp = await apiFetch(`${API_BASE}/api/alerts/recent-fires?${params}`);
    if (!resp.ok) throw new Error(t('Не удалось получить срабатывания'));
    return resp.json();
}
export async function createTelegramLink(): Promise<TelegramLinkInfo> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/telegram/link`, { method: 'POST' });
    if (!resp.ok) throw new Error(t('Не удалось создать ссылку привязки'));
    return resp.json();
}
export async function unlinkTelegram(): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/telegram`, { method: 'DELETE' });
    if (!resp.ok && resp.status !== 204) throw new Error(t('Не удалось отвязать Telegram'));
}
// Список алертов пользователя — плоский массив AlertOut + общее число в
// заголовке X-Total-Count (для пагинации в кабинете). ?limit (деф 200) & ?offset.
export async function listAlerts(opts?: { limit?: number; offset?: number }): Promise<AlertsPage> {
    const params = new URLSearchParams();
    if (opts?.limit != null) params.set('limit', String(opts.limit));
    if (opts?.offset != null) params.set('offset', String(opts.offset));
    const qs = params.toString();
    const resp = await apiFetch(`${API_BASE}/api/alerts${qs ? `?${qs}` : ''}`);
    if (!resp.ok) throw new Error(t('Не удалось загрузить уведомления'));
    const items: AlertInfo[] = await resp.json();
    // X-Total-Count может отсутствовать (старый бэк / прокси режет заголовок) —
    // фолбэк на длину текущей страницы, чтобы UI не падал.
    const totalHeader = resp.headers.get('X-Total-Count');
    const total = totalHeader != null ? Number(totalHeader) : items.length;
    return { items, total: Number.isFinite(total) ? total : items.length };
}
// История срабатываний одного алерта (alert_fires), новые сверху. Доступ:
// владелец|admin. total — из X-Total-Count. ?limit (деф 50) & ?offset.
export async function getAlertFires(
    alertId: number,
    opts?: { limit?: number; offset?: number },
): Promise<{ items: AlertFire[]; total: number }> {
    const params = new URLSearchParams();
    if (opts?.limit != null) params.set('limit', String(opts.limit));
    if (opts?.offset != null) params.set('offset', String(opts.offset));
    const qs = params.toString();
    const resp = await apiFetch(`${API_BASE}/api/alerts/${alertId}/fires${qs ? `?${qs}` : ''}`);
    if (!resp.ok) throw new Error(t('Не удалось загрузить историю срабатываний'));
    const items: AlertFire[] = await resp.json();
    const totalHeader = resp.headers.get('X-Total-Count');
    const total = totalHeader != null ? Number(totalHeader) : items.length;
    return { items, total: Number.isFinite(total) ? total : items.length };
}
// Admin-статистика алертов за период (created/deleted/paused/resumed) + снимок
// «сейчас» (active_now/with_fires/by_source/top_assets). GET /api/analytics/alerts-stats?days=
export async function getAlertsStats(range: AdminRange = {}): Promise<AlertsStats> {
    const params = new URLSearchParams();
    rangeParams(params, range);
    const qs = params.toString() ? `?${params}` : '';
    const resp = await apiFetch(`${API_BASE}/api/analytics/alerts-stats${qs}`);
    if (!resp.ok) throw new Error(t('Не удалось загрузить статистику уведомлений'));
    return resp.json();
}
export async function createAlert(payload: AlertCreatePayload): Promise<AlertInfo> {
    const resp = await apiFetch(`${API_BASE}/api/alerts`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
    });
    if (resp.status === 403) {
        const d = await resp.json().catch(() => ({}));
        throw new Error(d?.detail || d?.error?.message || t('Уведомления доступны на тарифе Basic и Pro'));
    }
    if (!resp.ok) throw new Error(t('Не удалось создать уведомление'));
    return resp.json();
}
export interface AlertBatchResult { created: number; skipped: number; errors: string[]; }
// Пакетное создание (группа активов) — ОДИН запрос вместо N, иначе N
// параллельных POST'ов пробивают nginx rate-limit (burst=20) → часть 503.
export async function createAlertsBatch(alerts: AlertCreatePayload[]): Promise<AlertBatchResult> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/batch`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ alerts }),
    });
    if (resp.status === 403) {
        const d = await resp.json().catch(() => ({}));
        throw new Error(d?.detail || d?.error?.message || t('Уведомления доступны на тарифе Basic и Pro'));
    }
    if (!resp.ok) throw new Error(t('Не удалось создать уведомления'));
    return resp.json();
}
export async function deleteAlert(id: number): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/${id}`, { method: 'DELETE' });
    if (!resp.ok && resp.status !== 204) throw new Error(t('Не удалось удалить уведомление'));
}
// Массовое удаление всех алертов пользователя (если случайно создал группу из 100).
export async function deleteAllAlerts(): Promise<{ deleted: number }> {
    const resp = await apiFetch(`${API_BASE}/api/alerts`, { method: 'DELETE' });
    if (!resp.ok) throw new Error(t('Не удалось удалить уведомления'));
    return resp.json();
}
export async function setAlertStatus(id: number, status: 'active' | 'paused'): Promise<AlertInfo> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/${id}?status=${status}`, { method: 'PATCH' });
    if (!resp.ok) {
        // 403 — подписка кончилась / лимит включённых: показываем причину с бэка.
        const body = await resp.json().catch(() => null) as { detail?: unknown } | null;
        throw new Error(typeof body?.detail === 'string' ? body.detail : t('Не удалось изменить уведомление'));
    }
    return resp.json();
}
// Таймфрейм источника сигнала ('5m'|'1h'|'1d') — только для oi_move/oi_participants/
// oi_level (см. TIMEFRAME_INDICATORS в api/routers/alerts.py); для остальных бэк вернёт 400.
export async function setAlertTimeframe(id: number, timeframe: '5m' | '1h' | '1d'): Promise<AlertInfo> {
    const resp = await apiFetch(`${API_BASE}/api/alerts/${id}?timeframe=${timeframe}`, { method: 'PATCH' });
    if (!resp.ok) throw new Error(t('Не удалось изменить таймфрейм'));
    return resp.json();
}

// ════════════════════════════════════════════════════════════════════════════
// Лента аномалий — всплывающие тосты + колокол. Бэкенд: /api/anomalies/*
// ════════════════════════════════════════════════════════════════════════════
export interface AnomalyDeepLink {
    route: string;            // '/oi' | '/funds-money'
    secid?: string;
    category?: string;
    clgroup?: string;
    interval?: number;
    mode?: string;
    variant?: string;
    period?: string;
}
export interface AnomalyItem {
    id: number;
    type: string;             // 'oi_move' | 'funds_flow' | 'oi_zscore' | 'oi_participants'
    asset_id: string;
    asset_name: string | null;
    clgroup: string | null;
    direction: string | null; // 'up' | 'down'
    headline: string;
    context: string | null;
    severity_value: number | null;
    signal_date: string | null;
    created_at: string | null;
    deep_link: AnomalyDeepLink;
    mine: boolean;                              // личная (твой сигнал сработал)
    link_required_tier: 'basic' | 'pro' | null; // gated-цель → апселл + дефолт
}
export interface ChannelPost {
    id: number;
    channel: string;             // username канала (FrameTool)
    channel_name: string | null; // человекочитаемо
    text: string | null;
    photo_url: string | null;
    link: string;                // t.me/<channel>/<post_id> — открывать внешней вкладкой
    posted_at: string | null;
}
export interface AnomalyFeed {
    items: AnomalyItem[];
    last_seen_id: number | null;  // серверный для залогиненных; null для гостя
    toasts_enabled: boolean;      // тумблер показа (гость → true, решает localStorage)
    channel_posts: ChannelPost[]; // новости каналов — секция в колоколе
    // true — сервер вырезал из ленты аномалии по открытым позициям (гость/Free,
    // тот же гейт, что у скринера сигналов). Без этого флага лента у Free просто
    // «полупустая» без объяснения — по нему рисуем нудж.
    oi_locked?: boolean;
    oi_required_tier?: string | null;
}

// Лента аномалий. apiFetch работает и для гостя (без токена бэкенд видит guest).
export async function getAnomalyFeed(
    opts?: { since?: number; limit?: number; maxAgeHours?: number },
): Promise<AnomalyFeed> {
    const params = new URLSearchParams();
    if (opts?.since != null) params.set('since', String(opts.since));
    if (opts?.limit != null) params.set('limit', String(opts.limit));
    if (opts?.maxAgeHours != null) params.set('max_age_hours', String(opts.maxAgeHours));
    const qs = params.toString();
    const resp = await apiFetch(`${API_BASE}/api/anomalies/feed${qs ? `?${qs}` : ''}`);
    if (!resp.ok) throw new Error(t('Не удалось загрузить ленту аномалий'));
    return resp.json();
}
// Сдвинуть серверный маркер «просмотрено» (только залогиненные; гость — localStorage).
export async function markAnomaliesSeen(lastId: number): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/anomalies/seen`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ last_id: lastId }),
    });
    if (!resp.ok) throw new Error(t('Не удалось пометить просмотренным'));
}
// Вкл/выкл всплывающие тосты (залогиненные; гость — localStorage).
export async function setAnomalyToasts(enabled: boolean): Promise<void> {
    const resp = await apiFetch(`${API_BASE}/api/anomalies/toggle`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
    });
    if (!resp.ok) throw new Error(t('Не удалось изменить настройку'));
}
// Создать личный сигнал из аномалии (кнопка «🔔 Получать»). 403 → текст с «тарифе»
// для handleTierError (апселл-модалка).
export async function subscribeAnomaly(id: number): Promise<{ ok: boolean; alert_id: number }> {
    const resp = await apiFetch(`${API_BASE}/api/anomalies/${id}/subscribe`, { method: 'POST' });
    if (resp.status === 403) {
        const d = await resp.json().catch(() => ({}));
        throw new Error(d?.detail || d?.error?.message || t('Сигналы доступны на тарифе Basic и Pro'));
    }
    if (!resp.ok) throw new Error(t('Не удалось создать сигнал'));
    return resp.json();
}
// Последние посты каналов для виджета «Новости каналов» на главной. Публичный
// эндпоинт (без auth) → голый fetch; при ошибке — пустой массив (виджет скрыт).
export async function getChannelPosts(limit = 12): Promise<ChannelPost[]> {
    try {
        const resp = await fetch(`${API_BASE}/api/anomalies/channel-posts?limit=${limit}`);
        if (!resp.ok) return [];
        return await resp.json();
    } catch {
        return [];
    }
}

// Список sectype, у которых есть свежие внутридневные данные позиций
// (open_interest interval=5). Используется в InstrumentSearchModal для бейджа
// «intraday». При любой ошибке — пустой массив (бейджи просто не показываются).
export async function getIntradayAssets(): Promise<string[]> {
    try {
        const resp = await fetch(`${API_BASE}/api/oi/intraday-assets`);
        if (!resp.ok) return [];
        const data = await resp.json();
        return data.sectypes ?? [];
    } catch {
        return [];
    }
}

// Активы с низкой активностью физлиц (медиана числа трейдеров за 5 торговых
// дней ниже порога релевантности) + сам порог. Пикер ОИ прячет их из
// дефолтного списка, но раскрывает поиском/избранным; при росте активности
// актив возвращается сам. Админам список показывается целиком с бейджем
// «скрыт» — чтобы залипший фетчер (активность обвалилась из-за бага, а не по
// рынку) было видно, а не молча терялось из списка.
// При любой ошибке — пустой список (ничего не прячем).
export interface LowActivityInfo {
    sectypes: string[];
    /** Порог релевантности (число физлиц-трейдеров) — для тултипа бейджа. */
    threshold: number | null;
}

export async function getLowActivityInfo(): Promise<LowActivityInfo> {
    try {
        const resp = await fetch(`${API_BASE}/api/oi/low-activity-assets`);
        if (!resp.ok) return { sectypes: [], threshold: null };
        const data = await resp.json();
        return { sectypes: data.sectypes ?? [], threshold: data.threshold ?? null };
    } catch {
        return { sectypes: [], threshold: null };
    }
}

// ═══════════════════════════════════════════════════════════════════
// Admin: Content news Kanban (/admin/content-news)
// ═══════════════════════════════════════════════════════════════════

export type ContentCandidateStatus =
  | 'candidate' | 'discarded' | 'pending' | 'draft_ready'
  | 'no_data' | 'in_review' | 'published' | 'rejected';

export interface ContentCandidate {
  id: number;
  status: ContentCandidateStatus;
  source: string | null;
  headline: string;
  tickers: string[];
  futures_ticker: string | null;
  event_type: string | null;
  importance_1_5: number | null;
  reasoning: string | null;
  matched_anomaly_id: number | null;
  thread_key: string | null;
  parent_candidate_id: number | null;
  forwards_count: number | null;
  created_at: string | null;
  updated_at: string | null;
  pending_expires_at: string | null;
  published_at: string | null;
  reviewer_action: string | null;
}

export interface ContentCandidateDetail extends ContentCandidate {
  raw_text: string | null;
  draft_text: string | null;
  synth_declined_reason: string | null;
  reviewer_id: number | null;
  thread: ContentCandidate[];
}

export interface ContentCandidateList {
  items: ContentCandidate[];
  total: number;
  limit: number;
  offset: number;
}

export async function listContentCandidates(
  status: ContentCandidateStatus,
  opts: { limit?: number; offset?: number; source?: string } = {},
): Promise<ContentCandidateList> {
  const params = new URLSearchParams({ status });
  if (opts.limit !== undefined) params.set('limit', String(opts.limit));
  if (opts.offset !== undefined) params.set('offset', String(opts.offset));
  if (opts.source) params.set('source', opts.source);
  const response = await apiFetch(`${API_BASE}/api/admin/content-candidates?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch content candidates');
  }
  return response.json();
}

export interface ContentCandidateSourceStats {
  source: string;
  total: number;
  by_status: Record<string, number>;
}

export async function getContentCandidateStatsBySource(): Promise<ContentCandidateSourceStats[]> {
  const response = await apiFetch(`${API_BASE}/api/admin/content-candidates/stats/by-source`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error('Failed to fetch content candidate source stats');
  }
  return response.json();
}

export async function getContentCandidateDetail(id: number): Promise<ContentCandidateDetail> {
  const response = await apiFetch(`${API_BASE}/api/admin/content-candidates/${id}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Кандидат не найден'));
    throw new Error('Failed to fetch content candidate detail');
  }
  return response.json();
}

export async function updateContentCandidateStatus(
  id: number,
  status: ContentCandidateStatus,
): Promise<ContentCandidate> {
  const response = await apiFetch(`${API_BASE}/api/admin/content-candidates/${id}`, {
    method: 'PATCH',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ status }),
  });
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Кандидат не найден'));
    if (response.status === 422) {
      const body = await response.json().catch(() => null);
      throw new Error(body?.detail || t('Недопустимый переход статуса'));
    }
    throw new Error('Failed to update content candidate status');
  }
  return response.json();
}

// ═══════════════════════════════════════════════════════════════════
// Admin: «Перекраска» — экспериментальный индикатор (/admin/repaint)
// ═══════════════════════════════════════════════════════════════════

export interface RepaintScreenerRow {
  sec_id: string;
  name: string;
  /** Изменение CDV за месяц, % от free float (со знаком). */
  repaint_pct: number;
  /** Отклонение CDV от среднего за месяц, % от free float. */
  dev_pct: number;
  close: number;
  ff_shares: number;
}

/** Таймфрейм ряда «Перекраски»: бакеты из часовых свечей (1ч / 4ч / 1д / 1н). */
export type RepaintTf = '1h' | '4h' | '1d' | '1w';

export interface RepaintPoint {
  time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  delta: number;
  /** CDV в штуках, накопленный с начала выбранного периода. */
  cdv: number;
  /** То же в % от free float: дельта каждой свечи делится на FF на её дату. */
  cdv_ff_pct: number;
  repaint_pct: number | null;
  /** Отклонение CDV от среднего за 30 дней, % от free float. */
  dev_pct: number | null;
  /** То же в штуках акций. */
  dev_shares: number | null;
}

export interface RepaintSeries {
  sec_id: string;
  name: string;
  tf: RepaintTf;
  window_days: number;
  ff_shares: number;
  ff_month: string;
  summary: {
    repaint_pct: number | null;
    dev_pct: number | null;
    cdv: number;
    close: number;
  };
  points: RepaintPoint[];
}

export async function getRepaintScreener(tf: RepaintTf = '4h'): Promise<{ window_days: number; tf: RepaintTf; rows: RepaintScreenerRow[] }> {
  const response = await apiFetch(`${API_BASE}/api/admin/repaint/screener?tf=${tf}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить скринер перекраски'));
  }
  return response.json();
}

export async function getRepaintSeries(secId: string, days = 365, tf: RepaintTf = '4h'): Promise<RepaintSeries> {
  const response = await apiFetch(
    `${API_BASE}/api/admin/repaint/series/${encodeURIComponent(secId)}?days=${days}&tf=${tf}`,
  );
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Нет данных по этому тикеру'));
    throw new Error(t('Не удалось загрузить данные перекраски'));
  }
  return response.json();
}

// ─── Админский дашборд: снимок состояния проекта ────────────────────────────
// Ключи приходят с бэкенда по-русски — они же и есть контракт (api/routers/dashboard.py).
// Переименовывать их на фронте значит держать два словаря вместо одного.

export interface DashboardProcess {
  имя: string;
  /** Идёт прямо сейчас: старт позже последнего финиша. */
  идёт?: boolean;
  идёт_сек?: number | null;
  /** ok / fail / degraded / молчит / неизвестно */
  состояние: string;
  часов_назад: number | null;
  длился_сек: number | null;
  заметка: string;
  /** Заметка по-человечески; сырая остаётся в `заметка`. */
  фраза?: string;
  /** true — «зелёный, но по сути ничего не сделано»; null — судить не по чему. */
  тревога?: boolean | null;
}

export interface DashboardOverview {
  снято: string;
  вердикт: 'работает' | 'сломано';
  молчат: string[];
  упали: string[];
  процессы: DashboardProcess[];
  воронка_постов: Record<string, number>;
  второй_мозг: Record<string, number>;
  стареющие_данные: Record<string, number>;
  хранилища: Array<{ таблица: string; размер: string; байт: number; строк: number }>;
  /** Живые цифры у узлов-источников карты; ключ — id узла из topology.ts. */
  источники?: Record<string, DashboardSource>;
  /** Что и сколько записал каждый процесс за сутки — из журнала прогонов. */
  журнал_сутки?: Record<string, { прогонов: number; строк: number | null; последний: string | null }>;
  из_кэша: boolean;
}

export interface DashboardSourceFact {
  ярлык: string; значение: string; подпись: string | null;
  /** Данные у источника отстали — не сбой нашего процесса, а возраст самой точки. */
  тревога: boolean;
}
export interface DashboardSource { заголовок: string; факты: DashboardSourceFact[] }

export async function getDashboardOverview(fresh = false): Promise<DashboardOverview> {
  const qs = fresh ? '?fresh=true' : '';
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/overview${qs}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить снимок состояния'));
  }
  return response.json();
}

export interface DashboardLiveProcess {
  имя: string;
  идёт: boolean;
  идёт_сек: number | null;
  состояние: string;
  закончил_сек_назад: number | null;
  длился_сек: number | null;
  заметка: string;
  фраза?: string;
  тревога?: boolean | null;
  /** Медиана длительности за 14 дней по журналу; null — истории ещё нет. */
  типично_сек?: number | null;
}

export interface DashboardLive {
  снято: string;
  процессы: DashboardLiveProcess[];
  идут: string[];
}

/** Лёгкое живое состояние процессов: без кэша, дёргается по SSE-событию. */
export async function getDashboardLive(): Promise<DashboardLive> {
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/live`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить живое состояние'));
  }
  return response.json();
}

// ─── Разбор кандидата в посты ───────────────────────────────────────────────

export interface PostListItem {
  id: number;
  статус: string;
  статус_подпись: string;
  источник: string;
  заголовок: string;
  тикеры: string[];
  фьючерс: string | null;
  тип_события: string | null;
  важность: number | null;
  вердикт: string | null;
  версия_брифа: number | null;
  создан: string | null;
  опубликован: string | null;
  есть_аномалия: boolean;
  есть_черновик: boolean;
  есть_разбор: boolean;
  шагов_следа: number;
}

export interface PostList {
  всего_по_фильтру: number;
  по_статусам: Record<string, number>;
  этапы: Array<{ код: string; подпись: string; сколько: number }>;
  кандидаты: PostListItem[];
}

export interface PostTraceStep {
  шаг: string; номер: number; источник: string; вопрос: string;
  нашлось: number | null; результат: string | null;
  исход: string; почему: string | null; мс: number | null;
}

export interface PostDetail {
  кандидат: Record<string, unknown> & {
    id: number; статус: string; статус_подпись: string; заголовок: string;
    текст_новости: string | null; тикеры: string[]; ссылка: string | null;
    тип_события: string | null; важность: number | null; создан: string | null;
    опубликован: string | null; версия_брифа: number | null;
  };
  шаг_н_хайп: { решение: boolean | null; когда: string | null; сдался: boolean };
  шаг_а_релевантность: { обоснование: string | null; истекает: string | null };
  шаг_б_данные: { проверен: string | null; аномалия: Record<string, unknown> | null };
  шаг_в_черновик: {
    текст: string | null; текст_ии: string | null; правил_человек: boolean;
    отказ: string | null; аннотация: string | null;
    профиль_стиля: Record<string, unknown> | null;
  };
  шаг_г_судья: {
    вердикт: string | null; провалено: string[]; замечания: string[];
    заметка: string | null; пункты: unknown; абзацы: unknown;
    правил: string | null; что_поправил: string | null; когда: string | null;
  };
  человек: { решение: string | null; причина: string | null; код_причины: string | null; уведомлён: string | null };
  новость: Record<string, unknown> | null;
  разгон_репостов: Array<{ минута: number; репостов: number }>;
  признан_хайпом: boolean | null;
  след: PostTraceStep[];
  /** Ходы по второму мозгу (шаг «мозг»): подсказка Шагу А, контексты компаний для брифа. */
  мозг: PostTraceStep[];
  /** Путь кандидата простыми фразами: шаг → две-три строки → тон (ok/warn/bad/neutral). */
  рассуждение: Array<{ код: string; заголовок: string; строки: string[]; тон: 'ok' | 'warn' | 'bad' | 'neutral' }>;
  журнал: Array<{ событие: string; код: string | null; причина: string | null; вердикт_тогда: string | null; когда: string | null }>;
  чего_нет: string[];
}

export async function getPostList(opts: {
  status?: string; ticker?: string; verdict?: string; q?: string;
  limit?: number; offset?: number;
} = {}): Promise<PostList> {
  const params = new URLSearchParams();
  for (const [k, v] of Object.entries(opts)) {
    if (v !== undefined && v !== '') params.set(k, String(v));
  }
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/posts?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить список кандидатов'));
  }
  return response.json();
}

export async function getPostDetail(id: number): Promise<PostDetail> {
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/posts/${id}`);
  if (!response.ok) {
    if (response.status === 404) throw new Error(t('Кандидат не найден'));
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить разбор'));
  }
  return response.json();
}

// ─── Граф владения и очередь сигналов ───────────────────────────────────────

export interface GraphNode {
  тикер: string; имя: string; сектор: string | null; в_справочнике: boolean;
  компонента: number; степень: number;
  казначейский: { доля_из_текста: number | null; снимок: string | null; снимку_дней: number | null; текст: string | null } | null;
}
export interface GraphEdge {
  id: number; от: string; к: string; вид: 'own' | 'link' | 'без_направления';
  косвенно: boolean; спорно: boolean; доля_из_текста: number | null;
  снимок: string | null; снимку_дней: number | null; уверенность: number | null;
  источник: string | null; ссылка: string | null; текст: string;
}
export interface OwnershipGraph {
  узлы: GraphNode[]; рёбра: GraphEdge[];
  компоненты: Array<{ номер: number; узлов: number }>;
  итого: Record<string, number>;
}
export async function getOwnershipGraph(): Promise<OwnershipGraph> {
  const r = await apiFetch(`${API_BASE}/api/admin/dashboard/graph`);
  if (!r.ok) throw new Error(r.status === 403 ? t('Доступ только для администратора') : t('Не удалось загрузить граф'));
  return r.json();
}

export interface OwnershipSignal {
  id: number; posted_at: string; tickers: string[]; snippet: string;
  strength: 'строгий' | 'широкий'; has_percent: boolean;
  edge_state: 'есть_ребро' | 'нет_ребра'; status: string; review_note: string | null;
}
export async function getOwnershipSignals(opts: { status?: string; only_strong?: boolean; limit?: number } = {}):
  Promise<{ очередь: OwnershipSignal[]; по_статусам: Record<string, number> }> {
  const p = new URLSearchParams();
  if (opts.status) p.set('status', opts.status);
  if (opts.only_strong) p.set('only_strong', 'true');
  if (opts.limit) p.set('limit', String(opts.limit));
  const r = await apiFetch(`${API_BASE}/api/admin/ownership-signals?${p}`);
  if (!r.ok) throw new Error(r.status === 403 ? t('Доступ только для администратора') : t('Не удалось загрузить сигналы'));
  return r.json();
}
/** Отметка разбора. Подтверждение НИЧЕГО не пишет в граф — ребро заводится руками. */
export async function reviewOwnershipSignal(id: number, status: 'подтверждён' | 'отклонён' | 'новый', note = ''):
  Promise<{ id: number; status: string }> {
  const p = new URLSearchParams({ status, note });
  const r = await apiFetch(`${API_BASE}/api/admin/ownership-signals/${id}?${p}`, { method: 'PATCH' });
  if (!r.ok) throw new Error(t('Не удалось сохранить отметку'));
  return r.json();
}

// ─── Пульс: журнал прогонов ─────────────────────────────────────────────────

export interface PulseHour { час: string; прогонов: number; записей: number; сбоев: number }
export interface PulseEvent {
  имя: string; когда: string; сек_назад: number; статус: string;
  длился_сек: number | null; записей: number | null; фраза: string; тревога: boolean | null;
}
export interface Pulse {
  снято: string; часов: number; по_часам: PulseHour[]; лента: PulseEvent[];
  ковёр: Array<{ имя: string; статус: string }>; всего_в_журнале: number;
}
export async function getDashboardPulse(hours = 24): Promise<Pulse> {
  const r = await apiFetch(`${API_BASE}/api/admin/dashboard/pulse?hours=${hours}`);
  if (!r.ok) throw new Error(r.status === 403 ? t('Доступ только для администратора') : t('Не удалось загрузить пульс'));
  return r.json();
}

// ─── Ныряние в базу: курируемые срезы ────────────────────────────────────────
// Срез описан на бэкенде целиком (api/routers/dashboard_db.py): колонки, фильтры,
// обязательные условия. Фронт только рисует то, что пришло, и ничего не знает о
// таблицах — белый список живёт на сервере.

export interface DbSliceMeta {
  код: string; имя: string; описание: string; таблица: string;
  строк: number | null; размер: string | null; обязательный_фильтр: string | null;
}
export interface DbSlices { группы: Array<{ группа: string; срезы: DbSliceMeta[] }> }

export interface DbFilterDef {
  ключ: string; подпись: string;
  /** text | ticker | select | number | bool | date | date_from | date_to */
  тип: string;
  обязателен: boolean; по_умолчанию: string | null; подсказка: string | null;
  варианты: Array<{ значение: string; подпись: string }> | null;
}
export interface DbColumnDef {
  ключ: string; подпись: string;
  /** text | long | int | num | pct | date | ts | arr | bool | json | ticker | candidate | pipeline | tg */
  тип: string;
}
export interface DbSliceResult {
  срез: {
    код: string; группа: string; имя: string; описание: string; таблица: string;
    окно_дней: number | null; макс_окно_дней: number | null; предупреждение: string | null;
    колонки: DbColumnDef[]; фильтры: DbFilterDef[];
  };
  фильтры_применены: Record<string, string>;
  пояснения: string[];
  всего: number; всего_с_потолком: boolean; предел: number; смещение: number;
  строки: unknown[][];
  /** Не сбой, а состояние: например, не задан обязательный фильтр. */
  ошибка: string | null;
}

export async function getDbSlices(): Promise<DbSlices> {
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/db/slices`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить список срезов'));
  }
  return response.json();
}

export async function getDbSlice(
  код: string, фильтры: Record<string, string>, limit = 100, offset = 0,
): Promise<DbSliceResult> {
  const params = new URLSearchParams();
  for (const [k, v] of Object.entries(фильтры)) if (v !== '') params.set(k, v);
  params.set('limit', String(limit));
  params.set('offset', String(offset));
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/db/slices/${encodeURIComponent(код)}?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Нет такого среза'));
    let detail = t('Не удалось загрузить срез');
    try { detail = (await response.json()).detail ?? detail; } catch { /* тело не JSON */ }
    throw new Error(detail);
  }
  return response.json();
}

// ─── Провалиться в индикатор ────────────────────────────────────────────────

export interface IndicatorPassport {
  id: string; имя: string; путь: string; методология: string | null; описание: string;
  пайплайны: string[]; узел_карты: string;
  срезы: Array<{ подпись: string; адрес: string }>;
  объект_подпись: string; есть_объекты: boolean; период_по_умолчанию: string;
}
export interface IndicatorFreshness { таблица: string; подпись: string; последняя: string | null; дней: number | null }
export interface IndicatorSeries { имя: string; ось: 'left' | 'right'; тип?: 'line' | 'bars'; точки: Array<[string, number]> }
export interface IndicatorDetail {
  индикатор: IndicatorPassport;
  объекты: Array<{ значение: string; подпись: string }>;
  выбран: string | null;
  период: string;
  ряды: IndicatorSeries[];
  засечки: Array<{ время: string; метка: string; описание: string }>;
  примечание: string | null;
  свежесть: IndicatorFreshness[];
  пропуски: { торговых_дней: number; пропущено: string[]; считается: boolean };
}

export async function getIndicatorList(): Promise<{ индикаторы: Array<IndicatorPassport & { свежесть: IndicatorFreshness[] }> }> {
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/indicators`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    throw new Error(t('Не удалось загрузить индикаторы'));
  }
  return response.json();
}

export async function getIndicatorDetail(id: string, obj?: string, period?: string): Promise<IndicatorDetail> {
  const params = new URLSearchParams();
  if (obj) params.set('obj', obj);
  if (period) params.set('period', period);
  const response = await apiFetch(`${API_BASE}/api/admin/dashboard/indicators/${encodeURIComponent(id)}?${params}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Нет такого индикатора'));
    throw new Error(t('Не удалось загрузить индикатор'));
  }
  return response.json();
}

// ─── Второй мозг: карта нодов ────────────────────────────────────────────────
// Ручки /api/internal/brain/* пускают и агентов по внутреннему токену, и админа
// по сессии. Здесь — второе.

export interface BrainNode {
  id: string; вид: string; заголовок: string; кратко: string | null; время: string | null;
  данные: Record<string, unknown> | null;
}
export interface BrainRingItem extends BrainNode { вес?: number | null; уровень?: string | null; способ?: string | null; на_дату?: string | null }
export interface BrainRing {
  связь: string; направление: 'вх' | 'исх'; сколько: number; свежее: string | null; старое: string | null;
  /** Лучший и худший уровень доверия среди рёбер кольца (A…D). */
  уровень?: string | null; уровень_худший?: string | null;
  последние: BrainRingItem[];
}
export interface BrainNodePage { узел: BrainNode; кольца: BrainRing[]; текст?: string | null; уровни?: Record<string, string> }
export interface BrainNeighbor extends BrainNode {
  связь: string; направление: 'вх' | 'исх'; вес: number | null;
  уровень?: string | null; способ?: string | null; на_дату?: string | null;
}
export interface BrainHolderReview {
  holder_norm: string; holder: string; company_id: string | null; method: string | null; confidence: number | null;
  status: string; candidates: Array<{ company_id: string; sim: number }> | null; reviewed_at: string | null; note: string | null;
  держит_в: string | null;
}
export interface BrainNameRule {
  id: number; pattern: string; company_id: string; ambiguous: boolean; enabled: boolean; source: string | null; note: string | null; размечено: number;
}
export interface BrainNeighbors { узел: string; связь: string | null; всего: number; предел: number; смещение: number; соседи: BrainNeighbor[] }
export interface BrainSearchHit extends BrainNode { почему: string }
export interface BrainPathStep { от: string; связь: string; направление: string; к: string; узел?: { вид: string; заголовок: string } | null }
export interface BrainPath { от: string; до: string; путь: BrainPathStep[] | null; шагов: number | null; просмотрено?: number }
export interface BrainStats {
  узлов: Record<string, number>; рёбер: Record<string, number>; всего_узлов: number; всего_рёбер: number;
  синхронизация: Array<{ источник: string; до: string | null; строк: number | null; когда: string | null }>;
}

async function brainFetch<T>(path: string, params: Record<string, string | number | undefined | null> = {}): Promise<T> {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== '') p.set(k, String(v));
  const qs = p.toString();
  const response = await apiFetch(`${API_BASE}/api/internal/brain/${path}${qs ? '?' + qs : ''}`);
  if (!response.ok) {
    if (response.status === 403) throw new Error(t('Доступ только для администратора'));
    if (response.status === 404) throw new Error(t('Такого узла в карте нет'));
    let detail = t('Второй мозг не ответил');
    try { detail = (await response.json()).detail ?? detail; } catch { /* тело не JSON */ }
    throw new Error(detail);
  }
  return response.json();
}

export const getBrainStats = () => brainFetch<BrainStats>('stats');
export const getBrainTop = (kind = 'company', limit = 30) => brainFetch<{ вид: string; узлы: Array<BrainNode & { связей: number }> }>('top', { kind, limit });
export const getBrainNode = (id: string, since?: number, perRing = 24, withText = false) =>
  brainFetch<BrainNodePage>(`node/${id}`, { since, per_ring: perRing, text: withText ? 'true' : undefined });
export const getBrainHolderQueue = (status = 'на_проверке') =>
  brainFetch<{ по_статусам: Record<string, number>; очередь: BrainHolderReview[] }>('review/holders', { status, limit: 200 });
export const getBrainNameRules = (ambiguous?: boolean) =>
  brainFetch<{ правила: BrainNameRule[] }>('review/names', { ambiguous: ambiguous === undefined ? undefined : String(ambiguous) });
async function brainPatch<T>(path: string, params: Record<string, string | number | boolean | undefined | null>): Promise<T> {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== '') p.set(k, String(v));
  const response = await apiFetch(`${API_BASE}/api/internal/brain/${path}?${p}`, { method: 'PATCH' });
  if (!response.ok) {
    let detail = t('Не удалось сохранить решение');
    try { detail = (await response.json()).detail ?? detail; } catch { /* тело не JSON */ }
    throw new Error(detail);
  }
  return response.json();
}
export const decideBrainHolder = (holderNorm: string, decision: 'подтверждено' | 'отклонено', companyId?: string) =>
  brainPatch<{ status: string }>(`review/holders/${encodeURIComponent(holderNorm)}`, { decision, company_id: companyId });
export const patchBrainNameRule = (id: number, fields: { enabled?: boolean; ambiguous?: boolean }) =>
  brainPatch<{ id: number }>(`review/names/${id}`, fields);
export interface BrainNameAudit {
  непроверенных: number;
  ждут_второго_мнения: number;
  убрано: number;
  /** Ярлыки новостей за 90 дней: тип события и роль компании (правила синка + ночной агент). */
  ярлыки?: { по_правилам: number; от_агента: number; без_типа: number };
  недели: Array<{ неделя: string; верно: number; неверно: number; неясно: number; точность: number | null }>;
  спорные: Array<{ id: string; компания: string | null; первое: string; первая_причина: string | null;
    второе: string; вторая_причина: string | null; текст: string }>;
  предложения: Array<{ id: number; company_id: string; компания: string | null; exclude_regex: string;
    examples: string[] | null; reason: string | null; created_at: string }>;
}
export const getBrainNameAudit = () => brainFetch<BrainNameAudit>('audit/names/summary');
export const decideBrainProposal = (id: number, decision: 'принять' | 'отклонить') =>
  brainPatch<{ id: number; status: string }>(`audit/proposals/${id}`, { decision });
export const decideBrainDispute = (id: string, decision: 'убрать' | 'оставить') =>
  brainPatch<{ id: string; decision: string }>('audit/names/decide', { id, decision });
export const getBrainNeighbors = (id: string, kind?: string, since?: number, limit = 100, offset = 0) =>
  brainFetch<BrainNeighbors>('neighbors', { id, kind, since, limit, offset });
export const getBrainSearch = (q: string, kind?: string, limit = 12, mode: 'word' | 'meaning' = 'word') =>
  brainFetch<{ запрос: string; найдено: BrainSearchHit[] }>('search', { q, kind, limit, mode });
export interface BrainGraphNode { id: string; вид: string; заголовок: string; степень: number; шаг?: number }
export interface BrainGraphEdge { от: string; к: string; связь: string; уровень: string | null; вес: number | null }
export interface BrainGraph { центр: string | null; глубина: number; узлы: BrainGraphNode[]; рёбра: BrainGraphEdge[]; мс: number }
export const getBrainGraph = (center?: string, depth = 2, news = false, perNode = 40) =>
  brainFetch<BrainGraph>('graph', { center, depth, news: news ? 'true' : undefined, per_node: perNode });
export const getBrainSimilar = (id: string, kind?: string, limit = 12) =>
  brainFetch<{ узел: string; похожие: Array<BrainNode & { сходство: number }> }>('similar', { id, kind, limit });
export const getBrainPath = (a: string, b: string) => brainFetch<BrainPath>('path', { a, b });

// ==================== ГЛАВНОЕ (/hot, только админы) ====================
// Витрина находок: отбор, подписи и ряды для компактных графиков карточек —
// api/services/hot.py. Графики рисует components/hot/HotCharts.tsx.

export interface HotLegsChart {
  type: 'legs';
  leg: 'long' | 'short' | 'nl' | 'ns';   // сторона находки: объём лонгов/шортов или число людей в них
  series: [string, number][];            // дата, значение стороны
  price?: (number | null)[];
  zone?: { from: string; label: string };
  start?: { date: string; value: number };
  now: { date: string; value: number };
}
export interface HotBarsChart {
  type: 'bars';
  unit: string;
  weekly: boolean;
  bars: [string, number][];
  hl: string;
  prev?: string;
  level?: number;
  run?: { from: string; to: string; label: string };
}
export interface HotSeasonChart {
  type: 'season';
  avg: [number, number, number][];
  cur: [number, number][];
  today: number;
  zone_to: number;
}
// r — изменение цены через каждый период из horizons; from/zone — окно прошлого сдвига (для показа на графике)
export interface HotPastCase {
  date: string; label: string; r: (number | null)[];
  from?: string; zone?: string;                                   // позиции: окно прошлого сдвига
  hl?: string; run?: { from: string; to: string; label: string } | null;   // фонды: столбик и серия случая
  curve?: [number, number][];                                     // сезонность: путь того года (торговый день, %)
}
export interface HotPast { title: string; horizons: string[]; cases: HotPastCase[]; base_up: number | null }
export interface HotTag { tone: 'fill' | 'accent' | 'pill' | 'muted'; text: string; note?: string }

export interface HotOiCard {
  kind: 'oi'; id: string; sectype: string; name: string; signal: string; tags: HotTag[]; date: string;
  chart: HotLegsChart; past?: HotPast;
}
export interface HotFlowsCard {
  kind: 'flows'; id: string; category: FundCategory; name: string; case: string; signal: string; amount: number;
  date_label: string; note?: string | null; chart: HotBarsChart; past?: HotPast;
}
export interface HotTradesCard {
  kind: 'trades'; id: string; isin: string; name: string; secid: string | null; signal: string; funds: string;
  amount: number; date_label: string; chart: HotBarsChart;
}
export interface HotSeasonCard {
  kind: 'season'; id: string; secid: string; sectype: string; stock?: boolean; name: string; signal: string; hits: string;
  date_label: string; chart: HotSeasonChart; past?: HotPast;
}
export type HotCard = HotOiCard | HotFlowsCard | HotTradesCard | HotSeasonCard;
export interface HotResponse { generated_at: string; as_of: string; cards: HotCard[]; errors?: string[] }

export async function getHot(): Promise<HotResponse> {
  const response = await apiFetch(`${API_BASE}/api/admin/hot`);
  if (!response.ok) throw new Error(t('Не удалось загрузить витрину'));
  return response.json();
}
