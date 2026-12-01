/**
 * PricingPage — страница тарифов.
 *
 * Загружает /api/billing/plans → показывает 3 тарифа (Free / Basic / Pro).
 * Переключатель "Месяц/Год" внутри каждой платной карточки.
 * Клик "Купить" → POST /api/billing/checkout → редирект на confirmation_url.
 *
 * Provider выбирается на бэке (factory.py):
 *   - tbank → confirmation_url ведёт на https://pay.tbank.ru/...
 *   - stub  → confirmation_url ведёт на /billing/stub (для dev без T-Bank ключей)
 *
 * Premium tier удалён 2026-05-19. Премиум-юзеры мигрированы в pro,
 * Вадим (id 2/4) и Тория (id 3/11) — в admin (полный доступ).
 */
import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { useTranslation } from 'react-i18next';
import { dateLocale } from '../i18n';
import {
  X, Heart,
  Grid3X3, BarChart3, Wallet, Activity, Scale,
  CalendarDays, Banknote, LayoutGrid, Settings,
  type LucideIcon,
} from 'lucide-react';
import { useAuth } from '../contexts/AuthContext';
import { useAnalytics } from '../contexts/AnalyticsContext';
import { apiFetch } from '../services/api';
import { trackEvent } from '../hooks/useYandexMetrica';
import { capturePurchaseSource, purchaseSourcePayload } from '../utils/purchaseSource';
import { captureTgPayToken, claimTgPayToken } from '../utils/tgPayClaim';
import { CSV_EXPORT_ENABLED, PUBLIC_API_ENABLED } from '../config/features';
import TierPlanCard, { TIER_META } from '../components/pricing/TierPlanCard';
import { ConsentRow, MethodOption } from '../components/pricing/CheckoutBits';
import { giftLabel, isSaleLive, parseSale, resetSaleCache, type RawPlans, type SaleTier } from '../hooks/useSale';
import { SaleHead } from '../components/sale/SaleParts';
import SaleCards, { type SaleCardAction } from '../components/sale/SaleCards';
import SwitchDownModal from '../components/sale/SwitchDownModal';
import {
  fetchCheckoutPreview, fmtDay, fmtDayLong, startsLater, type CheckoutPreview,
} from '../utils/checkoutPreview';
import {
  INTENT_PARAM_NAMES,
  emailStepUrl,
  pricingUrlWithIntent,
  readCheckoutIntent,
  signupUrlForIntent,
  type CheckoutIntent,
} from '../utils/checkoutIntent';

interface PlanVariant {
  plan_id: string;
  amount: number;
  duration_days: number;
  badge: string | null;
}

interface TierCard {
  tier: string;                  // 'free' / 'basic' / 'pro' / 'premium'
  title: string;
  description: string;
  monthly: PlanVariant | null;
  yearly: PlanVariant | null;
  is_current_default?: boolean;
}

interface PlansResponse {
  provider: 'stub' | 'tbank' | 'tbank_demo';
  currency: string;
  tiers: TierCard[];
  /** Только для provider=tbank — публичный terminalKey для SDK init (SpeedPay). */
  terminal_key?: string | null;
  /** Бесплатный пробный период включён (публичный флаг для гостевого CTA). */
  trial_enabled?: boolean;
  /** Длительность триала по tier'ам: {basic:14, pro:7}. */
  trial_days?: Record<string, number>;
  /**
   * Показывать ли кнопку «СБП — QR-код» в consent-модалке. Бэкенд отдаёт true
   * только тест-юзерам (BILLING_TEST_USER_IDS): QR-флоу вернули на проверку
   * после пробы 20.09.2026 — GetQr отвечает Success при сумме от 10 ₽.
   */
  sbp_qr_enabled?: boolean;
  /** Акция, если она сейчас идёт (api/billing/SALE.md). Разбирает parseSale. */
  sale?: RawPlans['sale'];
  /** Тест-аккаунт оплаты: тарифы показываются как покупателю, даже админу. */
  tester?: boolean;
}

/** Что окно оплаты показывает по акции: проценты и цены выбранного тарифа. */
interface SaleView {
  title: string;
  endsAt: number;
  tier: SaleTier;
}

// Зеркало api/billing/plans.py::TIER_LEVELS — для сравнения «выше/ниже».
// admin=99 — у админа полный доступ, тарифы скрываются.
const TIER_LEVELS: Record<string, number> = {
  guest: 0,
  free: 1,
  channel: 1.5,
  basic: 2,
  pro: 3,
  premium: 4,
  admin: 99,
};

// Тип ответа /api/billing/status — реальное состояние подписки user'а.
// В отличие от user.role (derived state), здесь актуальный plan_id и
// cancelled_at — для определения «продление same tier» vs «текущий план».
interface BillingStatus {
  tier: string;
  is_active: boolean;
  subscription_id: number | null;
  plan_id: string | null;
  cancelled_at: string | null;
  expires_at: string | null;
  trial_eligible?: boolean;   // можно ли предложить бесплатный пробный период
  // Персональный подарочный оффер (whitelist через env). Fallback для баннера:
  // если юзер закрыл FounderOfferBanner, оффер остаётся доступен здесь.
  founder_offer?: { tier: string; period: string; days: number; amount: number | null } | null;
}

export default function PricingPage() {
  const { t } = useTranslation();
  const { user, isAuthenticated } = useAuth();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const { track } = useAnalytics();
  const [data, setData] = useState<PlansResponse | null>(null);
  const [period, setPeriod] = useState<'monthly' | 'yearly'>('yearly'); // годовой по умолчанию (выгоднее)
  const [loading, setLoading] = useState(true);
  const [checkoutLoading, setCheckoutLoading] = useState<string | null>(null);
  // recurrent — hardcoded true в body /api/billing/checkout (см. confirmCheckout).
  // Раньше был toggle в ConsentModal, но создавал избыточный UX (юзер мог снять
  // галку и получить разовый платёж). Сейчас подписка ВСЕГДА с авто-продлением —
  // стандарт SaaS, снижает churn. Отменить юзер может в /profile.
  const [error, setError] = useState<string | null>(null);
  // billing — реальное состояние подписки user'а (через /api/billing/status).
  // Нужно для блокировки кнопок: с active basic нельзя купить тот же basic
  // или ниже. Со cancelled подпиской разрешаем продление того же tier'а.
  // null = ещё грузится или гость.
  const [billing, setBilling] = useState<BillingStatus | null>(null);

  // === Модалка подтверждения согласий ===
  // ФЗ-152 + общая гигиена: перед платежом юзер должен явно подтвердить
  // принятие Соглашения + Политики конфиденциальности (всегда), а если
  // активна опция авто-продления — ещё и Договор о рекуррентных платежах.
  // pendingPlanId — какой plan был кликнут, ждёт подтверждения юзера.
  // null = модалка закрыта.
  const [pendingPlanId, setPendingPlanId] = useState<string | null>(null);
  // Единый consent на все 3 документа сразу (Соглашение + Privacy + Recurrent).
  // Раньше было 2 чекбокса — UX-избыточно для юзеров (один документ-один чекбокс
  // когда они тематически связаны = noise). Теперь юзер одним кликом
  // подтверждает информированное согласие со всем legal-stack'ом, ссылки
  // на каждый документ открываются отдельно в новой вкладке.
  const [agreementConsent, setAgreementConsent] = useState<boolean>(false);
  // Триал ждёт подтверждения согласия (как pendingPlanId, но для /trial/start).
  const [pendingTrial, setPendingTrial] = useState<{ tier: string; period: 'monthly' | 'yearly' } | null>(null);
  // Покупка тарифа НИЖЕ действующего («Перейти на Basic»): то же pendingPlanId,
  // но окно другое (SwitchDownModal) и в запрос уходит switch_down.
  const [pendingSwitchDown, setPendingSwitchDown] = useState(false);
  // Предпросмотр покупки с сервера: сумма, срок, дата и сумма продления.
  // Хранится вместе с ключом запроса: ответ на прошлый выбор не должен
  // показаться в окне нового.
  const [previewState, setPreviewState] = useState<{ key: string; data: CheckoutPreview | null } | null>(null);
  // Момент окончания акции прошёл при открытой странице — перерисоваться.
  const [, setSaleEnded] = useState(0);

  // Email теперь собирается и подтверждается ДО оплаты (сразу после регистрации/
  // OAuth или в профиле). В чекауте поля email больше нет — вместо этого
  // handleCheckout не пускает неподтверждённых (см. ниже), а бэкенд дублирует
  // гейт в billing/service.py (anti-bypass).

  // Загружаем план при mount
  const loadPlans = () =>
    // apiFetch, а не голый fetch: terminal_key для SpeedPay backend отдаёт
    // ПО ЮЗЕРУ (новым — демо-терминал), для этого нужен Authorization.
    apiFetch('/api/billing/plans')
      .then(r => r.json())
      .then((d: PlansResponse) => {
        setData(d);
        setLoading(false);
      });
  useEffect(() => {
    loadPlans().catch(e => {
      setError(t('Не удалось загрузить тарифы'));
      setLoading(false);
      console.error(e);
    });
    // t — стабильный, планы грузим один раз при mount
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // === Акция ===
  // Всё акционное на странице живёт только пока сервер отдаёт акцию И её срок
  // не вышел: после окончания страница сама возвращается к обычному виду.
  const parsedSale = useMemo(() => parseSale(data), [data]);
  const sale = isSaleLive(parsedSale) && (user?.role !== 'admin' || !!data?.tester) ? parsedSale : null;
  const saleEndsAt = parsedSale?.endsAt;
  useEffect(() => {
    if (!saleEndsAt) return;
    const left = saleEndsAt - Date.now();
    if (left <= 0 || left > 2 ** 31 - 1) return;
    const id = setTimeout(() => { resetSaleCache(); setSaleEnded((n) => n + 1); }, left);
    return () => clearTimeout(id);
  }, [saleEndsAt]);
  // На акции с продажей только года месячный план оформить нельзя.
  const yearlyOnly = !!sale && !sale.monthlyAvailable;

  // Предпросмотр: что получит клиент, оплатив выбранный план сейчас.
  const previewKey = pendingPlanId ? `${pendingPlanId}|${pendingSwitchDown ? 1 : 0}` : null;
  useEffect(() => {
    if (!pendingPlanId || !previewKey) return;
    let alive = true;
    fetchCheckoutPreview(pendingPlanId, pendingSwitchDown).then((pv) => {
      if (alive) setPreviewState({ key: previewKey, data: pv });
    });
    return () => { alive = false; };
  }, [pendingPlanId, pendingSwitchDown, previewKey]);
  const preview = previewState && previewState.key === previewKey ? previewState.data : null;

  // Параллельно — реальный статус подписки user'а. Для гостя 401, billing=null.
  // Используется в render-time логике disabled-state кнопок (см. ниже).
  useEffect(() => {
    if (!isAuthenticated) {
      setBilling(null);
      return;
    }
    apiFetch('/api/billing/status')
      .then(r => (r.ok ? r.json() : null))
      .then((b: BillingStatus | null) => setBilling(b))
      .catch(() => setBilling(null));
  }, [isAuthenticated]);

  // Текущий tier пользователя (для подсветки "твоего" тарифа)
  const isTester = !!data?.tester;
  const currentTier = useMemo(() => {
    if (!isAuthenticated || !user) return 'guest';
    const role = (user.role || 'free').toLowerCase();
    // Тест-аккаунт оплаты с ролью admin проходит путь обычного покупателя.
    if (role === 'admin' && isTester) return 'free';
    return role === 'user' ? 'free' : role;
  }, [user, isAuthenticated, isTester]);

  // Клик "Купить" — открываем модалку согласий (НЕ создаём checkout сразу).
  // Гость → регистрация, но выбранный план едет с ним в ?next= и доигрывается
  // на возврате (см. эффект намерения ниже), а не теряется, как раньше.
  const handleCheckout = (rawPlanId: string, opts?: { switchDown?: boolean }) => {
    // Акция с продажей только года: месячный план (например, из старой ссылки
    // ?plan=basic_monthly) заменяем годовым того же тарифа.
    let planId = rawPlanId;
    if (yearlyOnly && data) {
      const owner = data.tiers.find((x) => x.monthly?.plan_id === rawPlanId);
      if (owner?.yearly) planId = owner.yearly.plan_id;
    }
    const intent: CheckoutIntent = { kind: 'plan', planId };
    if (!isAuthenticated) {
      navigate(signupUrlForIntent(intent));
      return;
    }
    // Гейт: оплатить можно только с подтверждённым email. Неподтверждённых ведём
    // подтверждать — synthetic (Telegram/VK без email) сначала на /add-email,
    // остальных на /verify-email (ввод кода). Бэкенд дублирует проверку.
    // next тащим с собой: после кода из письма юзер возвращается к своему плану.
    if (user && !user.is_verified) {
      navigate(emailStepUrl(
        user.requires_email_setup ? '/add-email' : '/verify-email',
        pricingUrlWithIntent(intent),
      ));
      return;
    }
    setError(null);
    setAgreementConsent(false);
    setPendingSwitchDown(!!opts?.switchDown);
    setPendingPlanId(planId);
  };

  // Закрыть модалку без покупки
  const closeConsent = () => {
    setPendingPlanId(null);
    setPendingSwitchDown(false);
    setPendingTrial(null);
    setAgreementConsent(false);
  };

  // Сервер отказал в оплате. 409 — цена на экране устарела (акция началась или
  // закончилась, лимит акции уже использован): перечитываем тарифы, чтобы
  // человек увидел актуальную сумму, а не платил по неожиданной.
  const failCheckout = (status: number, message: string) => {
    if (status === 409) {
      resetSaleCache();
      loadPlans().catch(() => { /* останутся прежние цены, текст ошибки объяснит */ });
    }
    setError(message);
    setCheckoutLoading(null);
    setPendingPlanId(null);
    setPendingSwitchDown(false);
  };
  // Поля запроса оплаты, общие для карты и СБП.
  const checkoutExtras = () => ({
    // Сумма, которую человек видит в окне: сервер сверит её со своей.
    ...(preview ? { expected_amount: preview.amount } : {}),
    ...(pendingSwitchDown ? { switch_down: true } : {}),
  });

  // Старт триала: гость → регистрация; неподтверждённый email → верификация;
  // иначе открываем consent-модалку в trial-режиме (tier+period с карточки).
  const handleTrialStart = (tier: string, trialPeriod: 'monthly' | 'yearly') => {
    const intent: CheckoutIntent = { kind: 'trial', tier, period: trialPeriod };
    if (!isAuthenticated) {
      navigate(signupUrlForIntent(intent));
      return;
    }
    if (user && !user.is_verified) {
      navigate(emailStepUrl(
        user.requires_email_setup ? '/add-email' : '/verify-email',
        pricingUrlWithIntent(intent),
      ));
      return;
    }
    setError(null);
    setAgreementConsent(false);
    setPendingPlanId(null);
    setPendingTrial({ tier, period: trialPeriod });
  };

  // === Метка источника из ?src= / ?feature= ===
  // Откуда пришли к тарифам (окно замка, плашка задержки, шапка). Запоминаем и
  // убираем из адреса, чтобы ссылкой из адресной строки метку не разносили.
  // Клик по призыву пишем здесь, а не в самом призыве: плашка уводит полной
  // перезагрузкой, и событие из неё терялось бы вместе с очередью трекера.
  // tgc — claim-токен бота оплаты (utils/tgPayClaim.ts), убираем из адреса вместе с меткой.
  useEffect(() => {
    const hadTg = captureTgPayToken(searchParams);
    const hadSrc = capturePurchaseSource(searchParams);
    if (hadSrc) track('upsell_click', { src: searchParams.get('src'), feature: searchParams.get('feature') });
    if (!hadSrc && !hadTg) return;
    const cleaned = new URLSearchParams(searchParams);
    cleaned.delete('src');
    cleaned.delete('feature');
    cleaned.delete('tgc');
    setSearchParams(cleaned, { replace: true });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // Пришёл из бота оплаты и уже вошёл (или только что вошёл) — привязываем чат.
  useEffect(() => {
    if (isAuthenticated) void claimTgPayToken();
  }, [isAuthenticated]);

  // === Намерение из ?plan= / ?trial= ===
  // Человек уже нажал «Оформить» — до регистрации или до подтверждения почты.
  // Просить его нажать ту же кнопку второй раз не за что: доигрываем клик за
  // него, то есть открываем окно согласий на выбранном тарифе. Если почта ещё
  // не подтверждена, handleCheckout сам уведёт на ввод кода и вернёт сюда же.
  const intentApplied = useRef(false);
  useEffect(() => {
    if (intentApplied.current || !data) return;
    const intent = readCheckoutIntent(searchParams);
    if (!intent) return;
    intentApplied.current = true;
    // Параметр одноразовый: перезагрузка страницы не должна открывать окно снова.
    const cleaned = new URLSearchParams(searchParams);
    INTENT_PARAM_NAMES.forEach((name) => cleaned.delete(name));
    setSearchParams(cleaned, { replace: true });

    // Гость сюда возвращается только одним путём: он закрыл окно регистрации,
    // куда его увёл клик «Оформить». Доигрывать клик в этом случае нельзя —
    // handleCheckout снова отправит его на /login?next=/pricing?plan=…, оттуда
    // закрытие снова сюда, и окно регистрации становится незакрываемым.
    // Оставляем человека на тарифах, только подкручиваем период под выбор.
    if (!isAuthenticated) {
      if (intent.kind === 'trial') setPeriod(intent.period);
      else {
        const guestOwner = data.tiers.find(
          (x) => x.monthly?.plan_id === intent.planId || x.yearly?.plan_id === intent.planId,
        );
        if (guestOwner) setPeriod(guestOwner.yearly?.plan_id === intent.planId ? 'yearly' : 'monthly');
      }
      return;
    }

    if (intent.kind === 'trial') {
      setPeriod(intent.period);
      handleTrialStart(intent.tier, intent.period);
      return;
    }
    // План ищем в загруженной сетке: по мусорному ?plan= открывать окно, из
    // которого бэкенд ответит 400, хуже, чем просто показать тарифы. Заодно
    // подтягиваем переключатель Месяц/Год к тому периоду, что человек выбрал.
    const owner = data.tiers.find(
      (x) => x.monthly?.plan_id === intent.planId || x.yearly?.plan_id === intent.planId,
    );
    if (!owner) return;
    setPeriod(owner.yearly?.plan_id === intent.planId ? 'yearly' : 'monthly');
    handleCheckout(intent.planId);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [data, searchParams, isAuthenticated]);

  // Подтверждение триала: создаём триал + привязку карты → редирект на T-Bank.
  const confirmTrial = async () => {
    if (!pendingTrial) return;
    const { tier, period: trialPeriod } = pendingTrial;
    setCheckoutLoading(`trial_${tier}`);
    setError(null);
    const src = purchaseSourcePayload();
    track('trial_start', { tier, period: trialPeriod, src: src.source, feature: src.source_feature });
    trackEvent('trial_start', { tier, period: trialPeriod, src: src.source });
    try {
      const resp = await apiFetch('/api/billing/trial/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tier, period: trialPeriod, consent: true, ...src }),
      });
      const body = await resp.json().catch(() => ({}));
      if (!resp.ok || !body.payment_url) {
        throw new Error(body.detail || body.error?.message || t('Не удалось начать пробный период'));
      }
      window.location.href = body.payment_url; // → привязка карты (T-Bank AddCard)
    } catch (e) {
      setError(e instanceof Error ? e.message : t('Ошибка'));
      setCheckoutLoading(null);
      setPendingTrial(null);
    }
  };

  /**
   * Привязка счёта по СБП: заявка на бэке (AddAccountQr) → экран /billing/sbp,
   * где юзер подтверждает привязку в банке. Денег здесь не двигается — первое
   * списание делает бэк сразу после подтверждения (ChargeQr).
   */
  const confirmSbpBinding = async () => {
    if (!pendingPlanId) return;
    const planId = pendingPlanId;
    const isPhone = typeof window !== 'undefined' && window.matchMedia('(pointer: coarse)').matches;
    // Телефон: банк открываем сразу, без лишнего тапа на /billing/sbp. Вкладку
    // заводим синхронно, пока жив жест клика — после await браузер заблокирует
    // её как попап. Не открылась (in-app webview) → на экране останется кнопка.
    const bankWin = isPhone ? window.open('', '_blank') : null;
    setCheckoutLoading(planId);
    setError(null);
    const src = purchaseSourcePayload();
    track('checkout_start', { plan: planId, rail: 'sbp_bind', src: src.source, feature: src.source_feature });
    trackEvent('checkout_start', { plan: planId, rail: 'sbp_bind', src: src.source });
    try {
      const resp = await apiFetch('/api/billing/sbp/bind', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        // Телефон — ссылка (откроем банк прямо), десктоп — картинка QR от
        // банка. Одна заявка = одна форма: вторая перебила бы первую.
        // consent — та самая галочка автосписания: бэкенд без неё заявку не примет
        // и запишет момент согласия на подписку.
        body: JSON.stringify({
          plan_id: planId,
          data_type: isPhone ? 'PAYLOAD' : 'IMAGE',
          consent: agreementConsent,
          ...checkoutExtras(),
          ...src,
        }),
      });
      const body = await resp.json().catch(() => ({}));
      if (!resp.ok || !body.payload) {
        bankWin?.close();
        failCheckout(resp.status, body.detail || body.error?.message || t('Не удалось начать привязку счёта'));
        return;
      }
      if (bankWin && body.data_type !== 'IMAGE') {
        bankWin.opener = null;
        bankWin.location.href = body.payload;
      } else {
        bankWin?.close();
      }
      navigate('/billing/sbp', {
        state: {
          subscription_id: body.subscription_id,
          payload: body.payload,
          data_type: body.data_type,
          plan_id: planId,
          amount: body.amount,
        },
      });
    } catch (e) {
      bankWin?.close();
      failCheckout(0, e instanceof Error ? e.message : t('Ошибка'));
    }
  };

  // Подтверждение: создаём checkout-сессию на бэке и редиректим на pay.tbank.ru
  const confirmCheckout = async (rail: 'card' | 'sbp' = 'card') => {
    if (!pendingPlanId) return;
    const planId = pendingPlanId;
    setCheckoutLoading(planId);
    setError(null);
    const src = purchaseSourcePayload();
    track('checkout_start', { plan: planId, rail, src: src.source, feature: src.source_feature });
    trackEvent('checkout_start', { plan: planId, rail, src: src.source });
    try {
      const resp = await apiFetch('/api/billing/checkout', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          plan_id: planId,
          return_url: `${window.location.origin}/billing/success`,
          recurrent: true,  // подписка ВСЕГДА с авто-продлением (toggle убран)
          // Галочка автосписания из окна оплаты: бэкенд отклонит recurrent без
          // неё и запишет момент согласия, версию текста и IP на подписку.
          consent: agreementConsent,
          rail,
          ...checkoutExtras(),
          ...src,
        }),
      });
      if (!resp.ok) {
        const errData = await resp.json().catch(() => ({}));
        failCheckout(resp.status, errData.detail || errData.error?.message || t('Ошибка создания платежа'));
        return;
      }
      const body = await resp.json();
      // Карта: full-page redirect на pay.tbank.ru (или /billing/stub).
      window.location.assign(body.confirmation_url);
    } catch (e) {
      failCheckout(0, e instanceof Error ? e.message : t('Ошибка'));
    }
  };

  // Можно ли нажать "Подтвердить": единый consent (Соглашение + Privacy +
  // Договор о рекуррентах). Email-валидации тут больше нет — он подтверждён до оплаты.
  const consentReady = agreementConsent;

  if (loading) return (
    <div className="max-w-6xl mx-auto p-8 text-center text-theme-secondary">{t('Загрузка тарифов...')}</div>
  );
  if (error && !data) return (
    <div className="max-w-6xl mx-auto p-8 text-center text-red-400">{error}</div>
  );
  if (!data) return null;

  // === Действующая подписка глазами карточек ===
  // У тест-аккаунта-админа /status отдаёт tier 'admin' — берём тариф подписки.
  const subTier = (b: BillingStatus) => (b.tier === 'admin' && b.plan_id ? b.plan_id.split('_')[0] : b.tier);
  const effectiveTierAll = billing?.is_active ? subTier(billing) : currentTier;
  const effectiveLevelAll = TIER_LEVELS[effectiveTierAll] ?? 0;
  const paidUntil = billing?.is_active ? fmtDay(billing.expires_at) : null;
  const tierTitle = (tier: string) => data.tiers.find((x) => x.tier === tier)?.title ?? tier;

  // Кнопка и подпись карточки на акции: гость и Free оформляют; подписчик того
  // же тарифа прибавляет год к своему сроку; с Basic на Pro — переход вверх с
  // пересчётом остатка; с Pro на Basic — окно перехода (SwitchDownModal).
  const saleAction = (p: SaleTier): SaleCardAction => {
    const cardLevel = TIER_LEVELS[p.tier] ?? 0;
    const busy = checkoutLoading === p.planId;
    const active = !!billing?.is_active;
    if (active && cardLevel < effectiveLevelAll) {
      const from = tierTitle(effectiveTierAll);
      return {
        label: t('Перейти на {{tier}}', { tier: p.title }),
        hint: <>{t('{{tier}} останется до {{date}},', { tier: from, date: paidUntil })}<br />{t('{{tier}} начнётся после него', { tier: p.title })}</>,
        onClick: () => handleCheckout(p.planId, { switchDown: true }),
        disabled: busy,
      };
    }
    if (active && cardLevel === effectiveLevelAll) {
      return {
        label: busy ? t('Создаём...') : t('Продлить {{tier}} на год', { tier: p.title }),
        hint: <>{t('Ваш тариф · оплачен до {{date}}', { date: paidUntil })}<br />{t('Год прибавится к этому сроку')}</>,
        onClick: () => handleCheckout(p.planId),
        disabled: busy,
      };
    }
    if (active && cardLevel > effectiveLevelAll) {
      const from = tierTitle(effectiveTierAll);
      return {
        label: busy ? t('Создаём...') : t('Перейти на {{tier}}', { tier: p.title }),
        hint: <>{t('{{tier}} начнётся сразу,', { tier: p.title })}<br />{t('остаток {{tier}} превратится в дополнительные дни', { tier: from })}</>,
        onClick: () => handleCheckout(p.planId),
        disabled: busy,
      };
    }
    return {
      label: busy ? t('Создаём...') : t('Оформить со скидкой'),
      onClick: () => handleCheckout(p.planId),
      disabled: busy,
    };
  };

  return (
    <div className="max-w-6xl mx-auto px-4 md:px-6 py-6 md:py-8">
      {sale ? (
        /* === Акция: шапка с таймером и карточки со скидкой (только год) === */
        <div className="bf-scene bf-pricing">
          <SaleHead sale={sale} titleAs="h1" />
          <SaleCards sale={sale} action={saleAction} />
          <p className="bf-fine">
            {t('Цена фиксируется на весь оплаченный год. Продление через год — по обычной цене годового тарифа, напомним за 3 дня до списания. Отключить автопродление можно в профиле в любой момент.')}{' '}
            <Link to="/offer#sale-terms" style={{ color: 'inherit', textDecoration: 'underline' }}>{t('Условия акции')}</Link>
          </p>
          <button
            type="button"
            className="bf-jump"
            onClick={() => document.getElementById('tariff-compare')?.scrollIntoView({ behavior: 'smooth', block: 'start' })}
          >
            {t('Что входит в тарифы')} ↓
          </button>
        </div>
      ) : (
      /* Заголовок без описательной подписи — оставляем чистый «Тарифы»,
          подробности по способам оплаты есть в блоке внизу. */
      <div className="text-center mb-6 md:mb-8">
        <h1 className="text-3xl md:text-4xl font-bold text-theme-primary">{t('Тарифы')}</h1>
      </div>
      )}

      {/* Плашка «Мы пересматриваем тарифный план» убрана 2026-08-24: тарифы
          зафиксированы, предупреждать не о чем. Способы оплаты раскрыты в
          блоке PaymentMethods внизу страницы. */}

      {/* Founder-оффер: персональный подарок (whitelist через env). Виден ТОЛЬКО
          юзеру, кому backend вернул founder_offer. Это fallback для глобального
          баннера: если юзер закрыл баннер, оффер не теряется — он здесь. Клик →
          тот же consent-модал (с раскрытием 30 дней/цены/даты) → /trial/start. */}
      {billing?.founder_offer && (
        <div
          className="mb-8 mx-auto max-w-3xl"
          style={{
            background: 'var(--bg-primary, #FBF7EF)',
            border: '2px solid var(--text-primary, #0A0A0A)',
            borderRadius: 14,
            boxShadow: '4px 4px 0 var(--text-primary, #0A0A0A)',
            padding: '18px 20px',
          }}
        >
          <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 8 }}>
            <span style={{
              display: 'inline-flex', alignItems: 'center', justifyContent: 'center',
              width: 32, height: 32, borderRadius: 9, flexShrink: 0,
              background: 'var(--accent, #FF5C2B)',
              border: '2px solid var(--text-primary, #0A0A0A)',
              boxShadow: 'var(--shadow-hard-chip, 2px 2px 0 var(--text-primary, #0A0A0A))',
            }}>
              <Heart size={17} strokeWidth={2.4} color="#fff" fill="#fff" />
            </span>
            <span style={{ fontWeight: 800, fontSize: 'var(--fs-lg, 1.15rem)' }}>
              {t('Спасибо, что были первым — дарим месяц Pro')}
            </span>
          </div>
          <p style={{ color: 'var(--text-secondary, #555)', fontSize: 'var(--fs-sm, 0.9rem)', lineHeight: 1.55, margin: '0 0 8px' }}>
            {t('Бесплатно {{n}} дней Pro. Для привязки карты спишется 1 ₽ и сразу вернётся; полное списание — только по окончании периода, если не отмените.', { n: billing.founder_offer.days })}
          </p>
          <p style={{ color: 'var(--text-secondary, #666)', fontSize: 'var(--fs-xs, 0.8rem)', lineHeight: 1.5, margin: '0 0 14px' }}>
            {t('Будем рады услышать ваш опыт — пишите')}{' '}
            <a href="https://t.me/TorSasha" target="_blank" rel="noopener noreferrer"
               style={{ color: 'var(--accent, #FF5C2B)', fontWeight: 700, textDecoration: 'none' }}>
              @TorSasha
            </a>
          </p>
          <button
            type="button"
            onClick={() => handleTrialStart('pro', 'monthly')}
            className="editorial-press"
            style={{
              minHeight: 48, padding: '12px 24px', borderRadius: 9,
              border: '2px solid var(--text-primary, #0A0A0A)',
              background: 'var(--accent, #FF5C2B)', color: '#fff', fontWeight: 800,
              fontSize: 'var(--fs-base, 1rem)', cursor: 'pointer',
              boxShadow: 'var(--shadow-hard-chip, 2px 2px 0 var(--text-primary, #0A0A0A))',
            }}
          >
            {t('Активировать месяц Pro')}
          </button>
        </div>
      )}


      {/* Баннер STUB-режима — показываем только если провайдер 'stub' */}
      {data.provider === 'stub' && (
        <div className="mb-6 mx-auto max-w-3xl rounded-xl border border-[color-mix(in_srgb,var(--warning)_40%,transparent)] bg-[color-mix(in_srgb,var(--warning)_10%,transparent)] px-4 py-3 text-sm text-[var(--warning)]">
          ⚙️ <strong>{t('Тестовый режим:')}</strong> {t('эквайринг ещё не подключён, платежи не спишутся.')}
        </div>
      )}

      {/* Переключатель Месяц / Год — компактный (2026-08-24): раньше был
          CTA-размера и перетягивал внимание с карточек. Размеры в px inline,
          а не Tailwind-классами: root font-size 20px делает rem-классы в 1.25x,
          и text-xs/py-1 дали бы не тот масштаб. */}
      {!sale && (<>
      <div className="flex justify-center mb-6">
        <div
          className="inline-flex rounded-full border"
          style={{ borderColor: 'var(--border-color)', backgroundColor: 'var(--bg-secondary)', padding: 2 }}
        >
          <button
            onClick={() => setPeriod('monthly')}
            className="rounded-full font-semibold transition-colors"
            style={{
              padding: '4px 12px',
              fontSize: 13,
              lineHeight: 1.3,
              backgroundColor: period === 'monthly' ? 'var(--bg-tertiary)' : 'transparent',
              color: period === 'monthly' ? 'var(--text-primary)' : 'var(--text-secondary)',
            }}
          >
            {t('Месяц')}
          </button>
          <button
            onClick={() => setPeriod('yearly')}
            className="rounded-full font-semibold transition-colors inline-flex items-center"
            style={{
              padding: '4px 12px',
              fontSize: 13,
              lineHeight: 1.3,
              gap: 5,
              backgroundColor: period === 'yearly' ? 'var(--bg-tertiary)' : 'transparent',
              color: period === 'yearly' ? 'var(--text-primary)' : 'var(--text-secondary)',
            }}
          >
            {t('Год')}
            <span
              className="rounded-full font-bold"
              style={{ background: 'var(--accent)', color: 'var(--bg-primary)', padding: '1px 6px', fontSize: 11 }}
            >
              −20%
            </span>
          </button>
        </div>
      </div>

      {/* Карточки тарифов — только платные (Basic/Pro), 2 колонки на десктопе,
          в стек на мобилке. Free-карточка убрана целиком (решение владельца
          2026-08-24): страница тарифов продаёт подписку, а бесплатный доступ
          не рекламирует. Что входит во Free, по-прежнему видно в сравнительной
          таблице ниже. Бэкенд продолжает отдавать free в /api/billing/plans —
          фильтруем на рендере, чтобы вернуть карточку одной строкой. */}
      <div className={`grid grid-cols-1 gap-4 md:gap-5 mx-auto ${
        data.tiers.some((x) => x.tier === 'channel') ? 'md:grid-cols-3 max-w-5xl' : 'md:grid-cols-2 max-w-3xl'}`}>
        {data.tiers.filter((x) => x.tier !== 'free').map((tier) => {
          const meta = TIER_META[tier.tier] || TIER_META.free;
          const variant = tier.tier === 'free' ? null : (period === 'yearly' ? tier.yearly : tier.monthly);

          // === Расширенная логика доступности тарифа ===
          // Источник истины — billing.tier (актуальный server-side state),
          // fallback на currentTier из user.role. Сравниваем уровни через
          // TIER_LEVELS (зеркало api/billing/plans.py).
          const effectiveTier = billing?.is_active ? subTier(billing) : currentTier;
          const effectiveLevel = TIER_LEVELS[effectiveTier] ?? 0;
          const cardLevel = TIER_LEVELS[tier.tier] ?? 0;

          const isAdmin = effectiveTier === 'admin';
          const isCurrent = effectiveTier === tier.tier;
          // Тот же тариф + тот же plan_id (period) = «текущий план», нельзя купить
          // повторно. Pro yearly + пытается купить Pro yearly → blocked.
          // НО: cancelled подписка → разрешаем продление (восстановление авто-продл).
          const isSamePlan =
            isCurrent &&
            !!variant &&
            billing?.plan_id === variant.plan_id &&
            !billing?.cancelled_at;
          // Tier ниже текущего → blocked (downgrade недоступен пока активная).
          // Tier ниже текущего: не блокируем, а ведём в окно перехода — старший
          // тариф дослужит оплаченный срок, новый начнётся после него.
          const isLowerTier = !isAdmin && !!billing?.is_active && cardLevel < effectiveLevel;
          // Tier выше текущего ИЛИ same-tier-other-period → можно покупать.
          // Тарифы скрыты для admin (у него и так full access).
          const isLocked = isSamePlan || isAdmin;

          // Можно ли начать бесплатный пробный период с этой карточки:
          // фича включена, tier платный, нет активной подписки, и юзер eligible
          // (гость — да, ведём в регистрацию; залогиненный — по trial_eligible).
          const trialDays = data.trial_days?.[tier.tier];
          const canTrial =
            tier.tier !== 'free' &&
            data.trial_enabled === true &&
            !!trialDays &&
            !isLocked &&
            !billing?.is_active &&
            (!isAuthenticated || billing?.trial_eligible === true);

          return (
            <TierPlanCard
              key={tier.tier}
              tier={tier.tier}
              title={tier.title}
              variant={variant}
              period={period}
              monthlyAmount={tier.monthly?.amount ?? null}
              trialDays={canTrial ? trialDays : null}
              isCurrent={isCurrent}
            >

              {/* Кнопка */}
              {tier.tier === 'free' ? (
                <button
                  disabled
                  className="w-full py-2.5 rounded-xl text-sm font-medium opacity-50 cursor-not-allowed border"
                  style={{ borderColor: 'var(--border-color)', color: 'var(--text-secondary)' }}
                >
                  {isCurrent ? t('Текущий тариф') : t('Доступен всем')}
                </button>
              ) : isLocked ? (
                <button
                  disabled
                  className="w-full py-2.5 rounded-xl text-sm font-medium opacity-50 cursor-not-allowed border"
                  style={{ borderColor: meta.color, color: meta.color }}
                  title={
                    isAdmin
                      ? t('У админа полный доступ ко всем функциям')
                      : t('Этот план уже активен. Изменить — после окончания текущего периода.')
                  }
                >
                  {isAdmin
                    ? t('Admin-доступ')
                    : t('Текущий план')}
                </button>
              ) : isLowerTier ? (
                <button
                  onClick={() => variant && handleCheckout(variant.plan_id, { switchDown: true })}
                  disabled={!variant || checkoutLoading === variant.plan_id}
                  className="w-full py-3 rounded-xl text-sm font-semibold transition-colors disabled:opacity-50 border"
                  style={{ borderColor: meta.color, color: meta.color, background: 'transparent' }}
                  title={t('{{tier}} останется до конца оплаченного срока, затем начнётся этот тариф', { tier: tierTitle(effectiveTier) })}
                >
                  {t('Перейти на {{tier}}', { tier: tier.title })}
                </button>
              ) : canTrial ? (
                <button
                  onClick={() => handleTrialStart(tier.tier, period)}
                  disabled={checkoutLoading === `trial_${tier.tier}`}
                  className="w-full py-3 rounded-xl text-sm font-semibold transition-colors disabled:opacity-50"
                  style={{ backgroundColor: meta.color, color: 'var(--bg-primary)' }}
                >
                  {checkoutLoading === `trial_${tier.tier}`
                    ? t('Открываем...')
                    : isAuthenticated
                      ? t('Попробовать {{n}} дней бесплатно', { n: trialDays })
                      : t('Зарегистрироваться и попробовать')}
                </button>
              ) : (
                <button
                  onClick={() => variant && handleCheckout(variant.plan_id)}
                  disabled={!variant || checkoutLoading === variant.plan_id}
                  className="w-full py-3 rounded-xl text-sm font-semibold transition-colors disabled:opacity-50"
                  style={{ backgroundColor: meta.color, color: 'var(--bg-primary)' }}
                >
                  {checkoutLoading === variant?.plan_id
                    ? t('Создаём...')
                    : (isCurrent && billing?.cancelled_at)
                      ? t('Продлить')
                      : (isCurrent && cardLevel === effectiveLevel)
                        ? t('Сменить период')
                        : (billing?.is_active && cardLevel > effectiveLevel)
                          ? t('Перейти на {{tier}}', { tier: tier.title })
                          : t('Оформить')}
                </button>
              )}
            </TierPlanCard>
          );
        })}
      </div>
      </>)}

      {/* Ошибка checkout */}
      {error && (
        <div className="mt-6 mx-auto max-w-xl rounded-xl border border-[color-mix(in_srgb,var(--danger)_40%,transparent)] bg-[color-mix(in_srgb,var(--danger)_10%,transparent)] px-4 py-3 text-sm text-[var(--danger)] text-center">
          {error}
        </div>
      )}

      {/* На акции карточки без списка возможностей — он здесь, отдельным блоком. */}
      {sale && (
        <div className="bf-divider" id="tariff-compare">
          <div className="bf-eyebrow">{t('Тарифы')}</div>
          <h2>{t('Что входит в каждый тариф')}</h2>
          <p>{t('Возможности те же, что и без акции — меняется только цена')}</p>
        </div>
      )}

      {/* Сравнительная таблица тарифов — детальная матрица по индикаторам */}
      <ComparisonMatrix bare={!!sale} />

      {/* Способы оплаты — обязательный блок по требованиям эквайринга Т-Банка
          (логотипы принимаемых ПС + логотип Банка-эквайера + URL на tbank.ru). */}
      <PaymentMethods />

      {/* Footer с FAQ */}
      <div className="mt-8 text-center text-sm text-theme-muted">
        <p>
          {t('Есть вопросы? Напиши в')}{' '}
          <a href="https://t.me/TorSasha" target="_blank" rel="noreferrer" className="text-theme-primary hover:underline">
            Telegram
          </a>
          {' '}{t('или на')}{' '}
          <a href="mailto:frameinfo@mail.ru" className="text-theme-primary hover:underline">
            frameinfo@mail.ru
          </a>
          . {t('Подробнее об')}{' '}
          <a href="/refund" className="text-theme-primary hover:underline">
            {t('условиях возврата')}
          </a>
          .
        </p>
      </div>

      {/* === Модалка подтверждения согласий ===
          Появляется при клике "Оформить картой". Юзер обязан подтвердить
          соглашение + (если выбрано) рекуррент перед редиректом на T-Bank.
          Это требование ФЗ-152 (явное согласие) + общая защита от
          случайных списаний. */}
      {pendingPlanId && pendingSwitchDown && (() => {
        const tcard = data.tiers.find(
          (x) => x.monthly?.plan_id === pendingPlanId || x.yearly?.plan_id === pendingPlanId,
        );
        if (!tcard) return null;
        return (
          <SwitchDownModal
            toTitle={tcard.title}
            yearly={tcard.yearly?.plan_id === pendingPlanId}
            preview={preview}
            hasSbp={!!data.sbp_qr_enabled}
            consent={agreementConsent}
            onConsentChange={setAgreementConsent}
            onConfirm={(rail) => (rail === 'sbp' ? confirmSbpBinding() : confirmCheckout('card'))}
            onClose={closeConsent}
            isLoading={checkoutLoading === pendingPlanId}
          />
        );
      })()}

      {pendingPlanId && !pendingSwitchDown && (
        <ConsentModal
          preview={preview}
          saleView={(() => {
            // Окно в оформлении акции — только для годового плана по цене акции.
            if (!sale) return undefined;
            const st = sale.tiers.find((x) => x.planId === pendingPlanId);
            return st ? { title: sale.title, endsAt: sale.endsAt, tier: st } : undefined;
          })()}
          planChoice={(() => {
            // Выбор периода прямо в модалке: карточка показывает годовой тариф
            // в пересчёте на месяц, а списывается сразу год — полную сумму
            // человек должен увидеть и подтвердить ДО ухода на форму банка.
            const tcard = data.tiers.find(
              (x) => x.monthly?.plan_id === pendingPlanId || x.yearly?.plan_id === pendingPlanId,
            );
            if (!tcard) return undefined;
            // Активный (не отменённый) план повторно купить нельзя — как isSamePlan на карточке.
            const activePlanId = billing?.is_active && !billing.cancelled_at ? billing.plan_id : null;
            return {
              title: tcard.title,
              selectedPlanId: pendingPlanId,
              // На акции с продажей только года месячного варианта нет; а годовой по
              // акции можно купить и поверх такого же активного (год прибавится).
              monthly: !yearlyOnly && tcard.monthly && tcard.monthly.plan_id !== activePlanId ? tcard.monthly : null,
              yearly: tcard.yearly && (sale || tcard.yearly.plan_id !== activePlanId) ? tcard.yearly : null,
              onSelect: (planId: string) => {
                setPendingPlanId(planId);
                setPeriod(planId === tcard.yearly?.plan_id ? 'yearly' : 'monthly');
              },
            };
          })()}
          agreementConsent={agreementConsent}
          onAgreementChange={setAgreementConsent}
          onConfirm={() => confirmCheckout('card')}
          // СБП (QR, рекуррент) — пока только тест-юзерам, см. sbp_qr_enabled.
          onConfirmSbp={data.sbp_qr_enabled ? confirmSbpBinding : undefined}
          onClose={closeConsent}
          isLoading={checkoutLoading === pendingPlanId}
          canConfirm={consentReady}
        />
      )}

      {/* Consent для триала: то же окно, но с раскрытием суммы/даты первого
          списания (ЗоЗПП ст.10) — информированное согласие на автосписание. */}
      {pendingTrial && (() => {
        const tcard = data.tiers.find((x) => x.tier === pendingTrial.tier);
        const v = pendingTrial.period === 'yearly' ? tcard?.yearly : tcard?.monthly;
        // Founder получает 30 дней (из founder_offer), остальные — публичные trial_days.
        const days = billing?.founder_offer
          ? billing.founder_offer.days
          : (data.trial_days?.[pendingTrial.tier] ?? 7);
        const chargeDate = new Date(Date.now() + days * 86400000)
          .toLocaleDateString(dateLocale(), { day: 'numeric', month: 'long' });
        return (
          <ConsentModal
            agreementConsent={agreementConsent}
            onAgreementChange={setAgreementConsent}
            onConfirm={confirmTrial}
            onClose={closeConsent}
            isLoading={checkoutLoading === `trial_${pendingTrial.tier}`}
            canConfirm={consentReady}
            trialInfo={{
              tierRu: pendingTrial.tier === 'pro' ? 'Pro' : 'Basic',
              days,
              amount: v?.amount ?? 0,
              periodRu: pendingTrial.period === 'yearly' ? t('год') : t('месяц'),
              chargeDate,
            }}
          />
        );
      })()}
    </div>
  );
}

/**
 * ConsentModal — модальное окно подтверждения согласия перед оплатой.
 *
 * ОДИН consent-чекбокс покрывает 3 документа:
 *   • Пользовательское соглашение
 *   • Политика конфиденциальности
 *   • Договор о регулярных (рекуррентных) платежах
 *
 * Раньше было 2 чекбокса + toggle auto-renewal — UX-избыточно. Сейчас:
 * подписка ВСЕГДА с авто-продлением, юзер одним кликом даёт информированное
 * согласие со всем legal-stack'ом. Каждый документ открывается по ссылке
 * в новой вкладке для review перед галкой.
 *
 * Email-поля тут больше нет — email подтверждается ДО оплаты (handleCheckout
 * не пускает неподтверждённых). Сюда доходят только verified-юзеры.
 */
function ConsentModal({
  agreementConsent,
  onAgreementChange,
  onConfirm,
  onConfirmSbp,
  onClose,
  isLoading,
  canConfirm,
  trialInfo,
  planChoice,
  preview,
  saleView,
}: {
  /** Предпросмотр покупки с сервера (null — ещё грузится или не нужен). */
  preview?: CheckoutPreview | null;
  /** Задан — окно в оформлении акции (макет 6-checkout.html). */
  saleView?: SaleView;
  // Checkout-режим: выбор периода с полной суммой списания (см. PeriodOption).
  planChoice?: {
    title: string;
    selectedPlanId: string;
    monthly: PlanVariant | null;
    yearly: PlanVariant | null;
    onSelect: (planId: string) => void;
  };
  agreementConsent: boolean;
  onAgreementChange: (v: boolean) => void;
  onConfirm: () => void;
  // Оплата через СБП (QR) — второй способ. Приходит только в checkout-режиме
  // (не trial) и только когда бэкенд отдал sbp_qr_enabled.
  onConfirmSbp?: () => void;
  onClose: () => void;
  isLoading: boolean;
  canConfirm: boolean;
  // Если задан — режим подтверждения бесплатного пробного периода (раскрытие
  // суммы/даты первого списания + явное согласие на автосписание).
  trialInfo?: { tierRu: string; days: number; amount: number; periodRu: string; chargeDate: string };
}) {
  const { t } = useTranslation();
  const amountStr = trialInfo ? trialInfo.amount.toLocaleString('ru-RU') : '';
  const fmt = (n: number) => n.toLocaleString('ru-RU', { maximumFractionDigits: 0 });
  const chosen = planChoice
    ? (planChoice.yearly?.plan_id === planChoice.selectedPlanId ? planChoice.yearly : planChoice.monthly)
    : null;
  const yearlySaving = planChoice?.monthly && planChoice.yearly
    ? planChoice.monthly.amount * 12 - planChoice.yearly.amount
    : 0;
  // Способ оплаты выбирается в ЭТОМ ЖЕ окне (вариант C, 24.11.2026): СБП по
  // умолчанию, если бэкенд её отдал (sbp_qr_enabled), иначе только карта/T-Pay.
  // Форма банка и привязка счёта у T-Bank — два разных вызова, поэтому
  // способ фиксируем до ухода с сайта и жмём одну кнопку.
  const hasSbp = !trialInfo && !!onConfirmSbp;
  const [method, setMethod] = useState<'sbp' | 'card'>(hasSbp ? 'sbp' : 'card');
  const payBySbp = hasSbp && method === 'sbp';

  // Сумма и период автосписания для текста согласия (ЗоЗПП/Единые правила:
  // согласие на автосписание — отдельное, неотмеченное, с суммой и периодом).
  // По акции сегодня списывается цена акции, а продление — по обычной цене
  // плана: в согласии стоит именно сумма продления и дата первого списания.
  const isSale = !!saleView && !trialInfo && !!chosen && chosen.plan_id === saleView.tier.planId;
  const payNow = preview && preview.plan_id === chosen?.plan_id
    ? preview.amount
    : isSale ? saleView!.tier.saleAmount : chosen?.amount ?? 0;
  const renewAt = preview && preview.plan_id === chosen?.plan_id ? fmtDay(preview.renew_at) : null;
  // Срок прибавляется к уже оплаченному и/или к нему добавлены дни за остаток
  // младшего тарифа — показываем итоговую дату одной строкой.
  const pv = preview && preview.plan_id === chosen?.plan_id ? preview : null;
  const termLine = pv && (startsLater(pv) || pv.bonus_days > 0)
    ? (pv.bonus_days > 0
      ? t('Остаток {{from}} превратится в {{n}} дн. — доступ до {{date}}', {
          from: (pv.bonus_from ?? '').replace(/^./, (c) => c.toUpperCase()), n: pv.bonus_days, date: fmtDay(pv.expires_at),
        })
      : t('Срок прибавится к оплаченному — доступ до {{date}}', { date: fmtDay(pv.expires_at) }))
    : null;
  const renewAmount = trialInfo ? trialInfo.amount : (isSale ? saleView!.tier.amount : chosen?.amount ?? 0);
  const renewPeriodRu = trialInfo
    ? trialInfo.periodRu
    : chosen && planChoice?.yearly && chosen === planChoice.yearly ? t('год') : t('месяц');
  // Ссылки на документы — цветом текста, только подчёркнуты (без акцента).
  const linkStyle = { color: 'inherit', textDecoration: 'underline' } as const;

  return (
    <div
      className="fixed inset-0 z-[100] flex items-center justify-center px-4 py-6"
      style={{ background: 'rgba(0,0,0,0.65)' }}
      onClick={onClose}
      role="dialog"
      aria-modal="true"
      aria-labelledby="consent-modal-title"
    >
      <div
        className="relative w-full max-w-md rounded-2xl border p-6 overflow-y-auto"
        style={{
          background: 'var(--bg-primary)',
          // Окно акции — как в макете: рамка цвета текста, без тени.
          borderColor: isSale ? 'var(--text-primary)' : 'var(--border-color)',
          borderWidth: isSale ? 1.5 : undefined,
          boxShadow: isSale ? 'none' : '0 24px 64px rgba(0,0,0,0.4)',
          maxHeight: 'calc(100dvh - 48px)',  // мобилка: не вылезать за экран, кнопка не скрыта
        }}
        onClick={(e) => e.stopPropagation()}
      >
        {/* Close X — 44px touch-target (мобилка) */}
        <button
          onClick={onClose}
          aria-label={t('Закрыть')}
          className="absolute top-2 right-2 w-11 h-11 rounded-full flex items-center justify-center transition-colors"
          style={{
            color: 'var(--text-secondary)',
            background: 'transparent',
          }}
          onMouseEnter={(e) => (e.currentTarget.style.background = 'var(--bg-tertiary)')}
          onMouseLeave={(e) => (e.currentTarget.style.background = 'transparent')}
        >
          <X size={18} />
        </button>

        <h2
          id="consent-modal-title"
          style={{
            fontSize: 'var(--fs-xl, 22px)',
            fontWeight: 800,
            letterSpacing: '-0.02em',
            color: 'var(--text-primary)',
            marginBottom: '0.4rem',
            paddingRight: '2rem',
          }}
        >
          {trialInfo ? t('Бесплатный пробный период') : planChoice ? t('Тариф {{tier}}', { tier: planChoice.title }) : t('Подтверждение')}
          {isSale && <span className="bf-tag" style={{ marginLeft: 10, verticalAlign: 4 }}>{saleView!.title}</span>}
        </h2>
        <p
          style={{
            fontSize: 'var(--fs-sm, 13px)',
            color: 'var(--text-secondary)',
            lineHeight: 1.5,
            marginBottom: trialInfo ? '0.75rem' : '1.25rem',
          }}
        >
          {trialInfo
            ? t('Бесплатно {{n}} дней, затем автоматическое списание.', { n: trialInfo.days })
            : isSale
              ? t('Цена акции действует до {{date}}', { date: fmtDayLong(saleView!.endsAt) })
              : t('Выберите период')}
        </p>

        {trialInfo && (
          <div
            style={{
              background: 'var(--bg-tertiary)',
              border: '1px solid var(--border-color)',
              borderRadius: 10,
              padding: '12px 14px',
              marginBottom: '1rem',
              fontSize: 'var(--fs-sm, 13px)',
              color: 'var(--text-secondary)',
              lineHeight: 1.5,
            }}
          >
            {t('Тариф')} <b>{trialInfo.tierRu}</b> — {t('бесплатно')} <b>{t('{{n}} дней', { n: trialInfo.days })}</b>. {t('Для привязки карты спишется')}{' '}
            <b>1&nbsp;₽</b> {t('и сразу вернётся. Первое полное списание')}{' '}
            <b>{amountStr} ₽</b> {t('за {{period}}', { period: trialInfo.periodRu })} — <b>{trialInfo.chargeDate}</b>, {t('и только если до этой даты не отмените. Отменить и отвязать карту можно в любой момент в профиле.')}
          </div>
        )}

        {isSale && (() => {
          // Окно акции: период один (год), поэтому вместо переключателя — метка.
          // В блоке четыре строки: скидка, цена в месяц (обычная зачёркнута),
          // сумма за год, подарок. Остальное — на странице тарифов.
          const st = saleView!.tier;
          const gift = giftLabel(pv ? pv.gift_days : st.giftDays, t);
          return (
            <div className="bf-pricebox mb-4">
              <span className="bf-period">{t('На год')} <b>−{st.pct}%</b></span>
              <div className="bf-pm">
                <s>{fmt(st.monthlyAmount)}&nbsp;₽</s>
                <strong>{fmt(Math.round(payNow / 12))}&nbsp;₽</strong>
                <span>{t('/мес')}</span>
              </div>
              <div className="bf-yr">{t('{{sum}} ₽ за год', { sum: fmt(payNow) })}</div>
              {gift && <div className="bf-gift">{gift}</div>}
              {termLine && <div className="bf-until">{termLine}</div>}
            </div>
          );
        })()}

        {!isSale && planChoice && chosen && (() => {
          // Вариант C: переключатель периода-«таблетка» + крупная цена за месяц.
          const isYear = chosen === planChoice.yearly;
          const yearDiscountPct = planChoice.monthly && planChoice.yearly && yearlySaving > 0
            ? Math.round((yearlySaving / (planChoice.monthly.amount * 12)) * 100)
            : 0;
          const perMonth = isYear ? Math.round(chosen.amount / 12) : chosen.amount;
          const pill = (selected: boolean) => ({
            minHeight: 40,
            padding: '0 16px',
            borderRadius: 999,
            fontSize: 14,
            fontWeight: 700,
            // Выбранный период — акцентным оранжевым, белый текст.
            background: selected ? 'var(--accent)' : 'transparent',
            color: selected ? '#fff' : 'var(--text-primary)',
            transition: 'background 0.18s ease, color 0.18s ease',
          });
          return (
            <div
              className="mb-4 flex flex-col items-center text-center"
              style={{ background: 'var(--bg-secondary)', borderRadius: 16, padding: '16px 16px 18px', gap: 10 }}
            >
              {planChoice.yearly && planChoice.monthly && (
                <div
                  role="radiogroup"
                  aria-label={t('Период оплаты')}
                  className="inline-flex"
                  style={{ background: 'var(--bg-tertiary)', borderRadius: 999, padding: 3, gap: 3 }}
                >
                  <button
                    type="button"
                    role="radio"
                    aria-checked={isYear}
                    disabled={isLoading}
                    onClick={() => planChoice.onSelect(planChoice.yearly!.plan_id)}
                    className="inline-flex items-center gap-1.5"
                    style={pill(isYear)}
                  >
                    {t('Ежегодно')}
                    {yearDiscountPct > 0 && (
                      <span style={{ fontSize: 10, fontWeight: 800, padding: '1px 6px', borderRadius: 999, background: isYear ? '#fff' : 'var(--accent)', color: isYear ? 'var(--accent)' : '#fff' }}>
                        −{yearDiscountPct}%
                      </span>
                    )}
                  </button>
                  <button
                    type="button"
                    role="radio"
                    aria-checked={!isYear}
                    disabled={isLoading}
                    onClick={() => planChoice.onSelect(planChoice.monthly!.plan_id)}
                    style={pill(!isYear)}
                  >
                    {t('Помесячно')}
                  </button>
                </div>
              )}
              <div className="flex items-baseline justify-center gap-1.5">
                <span style={{ fontSize: 40, fontWeight: 800, letterSpacing: '-0.03em', lineHeight: 1.05, color: 'var(--text-primary)', whiteSpace: 'nowrap' }}>
                  {fmt(perMonth)}&nbsp;₽
                </span>
                <span style={{ fontSize: 15, fontWeight: 600, color: 'var(--text-secondary)' }}>{t('/мес')}</span>
              </div>
              <span style={{ fontSize: 13, color: 'var(--text-secondary)' }}>
                {isYear
                  ? (yearlySaving > 0
                    ? t('{{sum}} ₽ раз в год · экономия {{save}} ₽', { sum: fmt(chosen.amount), save: fmt(yearlySaving) })
                    : t('{{sum}} ₽ раз в год', { sum: fmt(chosen.amount) }))
                  : t('Списание {{sum}} ₽ каждый месяц', { sum: fmt(chosen.amount) })}
              </span>
              {termLine && <span className="bf-until" style={{ marginTop: 0 }}>{termLine}</span>}
            </div>
          );
        })()}

        {hasSbp && (
          <div role="radiogroup" aria-label={t('Способ оплаты')} className="mb-4">
            <div
              className="mb-2"
              style={{ fontSize: 12, fontWeight: 600, letterSpacing: '0.06em', textTransform: 'uppercase', color: 'var(--text-secondary)' }}
            >
              {t('Способ оплаты')}
            </div>
            <MethodOption
              kind="sbp"
              selected={method === 'sbp'}
              disabled={isLoading}
              onSelect={() => setMethod('sbp')}
              title={t('Система быстрых платежей')}
              note={t('Без ввода данных карты')}
            />
            <MethodOption
              kind="tpay"
              selected={method === 'card'}
              disabled={isLoading}
              onSelect={() => setMethod('card')}
              title={t('Картой или T-Pay')}
              note={t('Карта любого банка, Мир, T-Pay')}
            />
          </div>
        )}

        {chosen && !isSale && (
          <div
            className="flex items-baseline justify-between gap-3 mb-4 pt-3"
            style={{ borderTop: '1px solid var(--border-color)' }}
          >
            <span style={{ fontSize: 'var(--fs-sm, 13px)', color: 'var(--text-secondary)' }}>
              {t('Спишется сегодня')}
            </span>
            <span style={{ fontSize: 18, fontWeight: 800, color: 'var(--text-primary)', whiteSpace: 'nowrap' }}>
              {fmt(payNow)} ₽
            </span>
          </div>
        )}

        {/* Отдельное НЕОТМЕЧЕННОЕ согласие на автосписание с суммой и периодом.
            Соглашение принимается кнопкой оплаты (ГК 438 п.3), Политика —
            только ссылка (152-ФЗ ст.18.1: публикуется, «соглашаться» не нужно). */}
        <ConsentRow
          checked={agreementConsent}
          onChange={onAgreementChange}
          label={
            <>
              {t('Согласен на автоматическое списание')}{' '}
              {t('{{sum}} ₽ раз в {{period}}', { sum: fmt(renewAmount), period: renewPeriodRu })}
              {isSale && (
                <> — {renewAt
                  ? t('по обычной цене, первое {{date}}', { date: renewAt })
                  : t('по обычной цене')} —</>
              )}{' '}
              {t('по')}{' '}
              <Link to="/recurring" target="_blank" style={linkStyle}>
                {t('Договору о рекуррентных платежах')}
              </Link>
              .{' '}
              <span style={{ color: 'var(--text-muted)' }}>
                {t('Напомним за 3 дня до списания. Отключить автопродление и удалить карту можно в профиле.')}
              </span>
            </>
          }
        />

        <button
          onClick={payBySbp ? onConfirmSbp : onConfirm}
          disabled={!canConfirm || isLoading}
          className="w-full mt-3 py-3 rounded-xl text-sm font-bold transition-colors disabled:opacity-50 disabled:cursor-not-allowed"
          style={{
            background: 'var(--accent)',
            color: 'var(--bg-primary)',
            minHeight: 48,
          }}
        >
          {isLoading
            ? (trialInfo ? t('Открываем…') : t('Создаём…'))
            : trialInfo
              ? t('Начать бесплатно')
              : isSale
                ? t('Оплатить {{sum}} ₽', { sum: fmt(payNow) })
                : t('Оплатить')}
        </button>
        {!canConfirm && !isLoading && (
          <p className="mt-2 text-center" style={{ fontSize: 12, color: 'var(--text-secondary)' }}>
            {t('Отметьте согласие на автосписание, чтобы продолжить')}
          </p>
        )}
        <p className="mt-3 text-center" style={{ fontSize: 12, color: 'var(--text-secondary)', lineHeight: 1.5 }}>
          {trialInfo ? t('Нажимая «Начать бесплатно», вы принимаете') : t('Нажимая «Оплатить», вы принимаете')}{' '}
          <Link to="/agreement" target="_blank" style={linkStyle}>
            {t('Пользовательское соглашение')}
          </Link>
          . {t('Как мы обрабатываем данные — в')}{' '}
          <Link to="/privacy" target="_blank" style={linkStyle}>
            {t('Политике конфиденциальности')}
          </Link>
          .
        </p>
      </div>
    </div>
  );
}

/**
 * ComparisonMatrix — детальная таблица сравнения тарифов по каждому индикатору.
 * Источник истины — api/billing/features.py. Здесь — hand-crafted, потому что
 * нужно человекочитаемое описание каждой строки, а не raw matrix.
 *
 * Mobile (< 640px): table расщепляется в 3 card-секции (по tier'у) через CSS.
 * Desktop: классическая горизонтальная матрица 3 столбца × N строк.
 */
/** bare — без своей рамки и заголовка: на акции их даёт блок над таблицей. */
function ComparisonMatrix({ bare = false }: { bare?: boolean }) {
  const { t } = useTranslation();
  // Структура: [section_title, icon, [row_label, free_val, basic_val, pro_val]]
  // Строки — русские ключи, переводятся при рендере через t().
  // Иконки взяты из methodology-страниц индикаторов — единый visual язык.
  const sections: Array<{
    title: string;
    icon: LucideIcon;
    rows: Array<[string, string, string, string]>;
  }> = [
    {
      title: 'Карта рынка',
      // Карта полностью бесплатна с 2026-08-10 (features.py: heatmap).
      icon: Grid3X3,
      rows: [
        ['Доступные режимы', 'IMOEX + Все акции', 'IMOEX + Все акции', 'IMOEX + Все акции'],
      ],
    },
    {
      title: 'Открытые позиции',
      icon: BarChart3,
      // 2026-08-10: таймфреймы, история и настройки среза открыты всем; за
      // Basic остаются юрлица, число трейдеров и real-time (features.py).
      rows: [
        ['Активов', 'Все 65', 'Все 65', 'Все 65'],
        ['Таймфреймы', '5 мин + часовой + дневной', '5 мин + часовой + дневной', '5 мин + часовой + дневной'],
        ['История', 'Вся', 'Вся', 'Вся'],
        // Два флага матрицы (clgroup_yur + metric_traders) одной строкой —
        // открываются вместе на Basic, как и в карточках выше.
        ['Данные по юрлицам и число трейдеров', '—', 'Да', 'Да'],
        ['Задержка данных', '24 часа', 'Без задержки', 'Без задержки'],
        // Лента сигналов: с 2026-11-22 открыта free с задержкой в день, как и
        // график (features.py: oi_screener.data_delay_hours). Было '—' с 2026-08-09.
        ['Скринер сигналов', 'С задержкой 24 часа', 'Да', 'Да'],
      ],
    },
    {
      title: 'Деньги в фондах',
      icon: Wallet,
      rows: [
        ['Фондов', 'Все', 'Все', 'Все'],
        ['Таймфреймы', 'Все', 'Все', 'Все'],
        // История открыта всем с 2026-08-10 (features.py: funds_money).
        ['История', 'Вся', 'Вся', 'Вся'],
        // funds_money.fund_picker — своя подвыборка фондов с Basic (2026-08-09).
        ['Выбор конкретных фондов', '—', 'Да', 'Да'],
      ],
    },
    {
      title: 'Сделки фондов',
      icon: Wallet,
      // Раздел открыт всем (fund_trades_access=true). С 2026-08-10 задержки нет
      // ни на витрине с карточкой фонда, ни в «Общем портфеле», ни «По бумаге» —
      // строку про свежий срез убрали, чтобы не обещать платное там, где не берём.
      // Платными остаются два инструмента: свой пул фондов (fund_picker) и
      // произвольный диапазон месяцев (custom_range).
      rows: [
        ['Выбор конкретных фондов', '—', 'Да', 'Да'],
        ['Свой период сравнения', '—', 'Да', 'Да'],
      ],
    },
    {
      title: 'Сила рынка',
      icon: Activity,
      // Индикатор полностью бесплатен с 2026-08 (features.py: strength) —
      // таблица обязана это отражать, иначе обещаем платное там, где не берём.
      rows: [
        ['Вселенные', 'IMOEX + 100 акций', 'IMOEX + 100 акций', 'IMOEX + 100 акций'],
        ['Долларовый режим', 'Да', 'Да', 'Да'],
        ['История', 'Вся', 'Вся', 'Вся'],
      ],
    },
    {
      title: 'Индикатор Баффетта',
      icon: Scale,
      rows: [
        ['Режимы', 'Кап / ВВП + Кап / M2', 'Кап / ВВП + Кап / M2', 'Кап / ВВП + Кап / M2'],
        ['История', 'Вся', 'Вся', 'Вся'],
        ['Кастомные диапазоны', 'Да', 'Да', 'Да'],
      ],
    },
    {
      title: 'Сезонность',
      icon: CalendarDays,
      // База бесплатна с 2026-08 (features.py: seasonality) — все активы, все
      // режимы включая внутридневной, вся история на всех тирах. Фильтры серий
      // «Без выбросов» / «Без дивидендных гэпов» — с Basic (2026-08-24).
      rows: [
        ['Активов', 'Все', 'Все', 'Все'],
        ['Режимы', 'Все + внутри дня', 'Все + внутри дня', 'Все + внутри дня'],
        ['История', 'Вся', 'Вся', 'Вся'],
        ['Фильтры «Без выбросов» и «Без дивидендных гэпов»', '—', 'Да', 'Да'],
      ],
    },
    {
      title: 'Поток капитала',
      icon: Banknote,
      // Задержку данных сняли 2026-08, а 2026-08-10 открыли всем и состав
      // участников с ручными фильтрами (по умолчанию виден розничный срез,
      // остальные категории включаются в пикере) — индикатор бесплатен.
      rows: [
        ['История', 'Вся', 'Вся', 'Вся'],
        ['Участники', 'Все', 'Все', 'Все'],
        ['Фильтры по категориям', 'Да', 'Да', 'Да'],
      ],
    },
    {
      title: 'Каталог фондов',
      icon: LayoutGrid,
      rows: [
        ['Доступ', 'Полный', 'Полный', 'Полный'],
      ],
    },
    {
      title: 'Общие фичи',
      icon: Settings,
      rows: [
        // Квоты features.py: telegram_alerts_quota 2/20/100 — включённых одновременно.
        ['Активные уведомления одновременно', '2', '20', '100'],
        // Вход в /sandbox гейтится на Pro (SandboxEntryButton).
        ['Свой терминал (рабочий стол с индикаторами)', '—', '—', 'Да'],
        // Токен расширения выдаётся только Pro (require_pro, ExtensionTokenSection).
        ['Индикаторы в терминале Т-Инвестиций (расширение)', '—', '—', 'Да'],
        // KILL-SWITCH (config/features.ts) — раздельный: экспорт включён
        // 01.09.2026, публичный API ещё скрыт до запуска.
        ...(CSV_EXPORT_ENABLED
          ? ([['Экспорт CSV / Excel', '—', '—', 'Да']] as [string, string, string, string][])
          : []),
        ...(PUBLIC_API_ENABLED
          ? ([['API-доступ', '—', '—', 'Да']] as [string, string, string, string][])
          : []),
      ],
    },
  ];

  // ── Стили cells ─────────────────────────────────────────────────
  const subRowLabelStyle: React.CSSProperties = {
    padding: '11px 12px 11px 48px',  // 48px indent — выравнивается под текст заголовка (12 + 28 icon + 8 gap)
    fontSize: 'var(--fs-sm)',
    color: 'var(--text-secondary)',
    borderBottom: '1px solid color-mix(in srgb, var(--border-color) 60%, transparent)',
    verticalAlign: 'middle',
    lineHeight: 1.4,
  };

  const valueCellBase: React.CSSProperties = {
    padding: '11px 12px',
    fontSize: 'var(--fs-sm)',
    textAlign: 'center',
    borderBottom: '1px solid color-mix(in srgb, var(--border-color) 60%, transparent)',
    verticalAlign: 'middle',
    lineHeight: 1.4,
  };

  /** Стилизация ячейки значения с учётом «—» (отсутствие). */
  const valueStyle = (
    value: string,
    tier: 'free' | 'basic' | 'pro',
  ): React.CSSProperties => {
    const isAbsent = value === '—';
    if (isAbsent) {
      return { ...valueCellBase, color: 'var(--text-muted)', opacity: 0.55 };
    }
    if (tier === 'free') {
      return { ...valueCellBase, color: 'var(--text-muted)' };
    }
    if (tier === 'basic') {
      return { ...valueCellBase, color: 'var(--text-primary)' };
    }
    // pro — accent + bold для подсвечивания «топового» предложения
    return {
      ...valueCellBase,
      color: 'var(--accent)',
      fontWeight: 700,
    };
  };

  const headerStyle: React.CSSProperties = {
    padding: '12px',
    textAlign: 'center',
    fontWeight: 700,
    textTransform: 'uppercase',
    letterSpacing: '0.08em',
    fontSize: 'var(--fs-2xs)',
    color: 'var(--text-secondary)',
    borderBottom: '2px solid var(--text-primary)',
  };

  return (
    <div className={bare ? 'mt-8' : 'mt-12 pt-8 border-t'} style={{ borderColor: 'var(--border-color)' }}>
      {!bare && (
      <h3
        className="text-center mb-6 font-bold"
        style={{
          color: 'var(--text-primary)',
          fontSize: 'var(--fs-lg)',
          letterSpacing: '0.01em',
        }}
      >
        {t('Что входит в каждый тариф')}
      </h3>
      )}

      <div className="overflow-x-auto -mx-4 px-4 styled-scrollbar">
        <table
          style={{
            width: '100%',
            borderCollapse: 'collapse',
            tableLayout: 'fixed',
            minWidth: 640,
          }}
        >
          <thead>
            <tr>
              <th style={{ ...headerStyle, textAlign: 'left', width: '38%' }}>{t('Возможность')}</th>
              <th style={headerStyle}>Free</th>
              <th style={{ ...headerStyle, color: 'var(--accent)' }}>Basic</th>
              <th style={{ ...headerStyle, color: 'var(--accent)' }}>Pro</th>
            </tr>
          </thead>
          <tbody>
            {sections.map((section, si) => {
              const Icon = section.icon;
              return (
                <React.Fragment key={si}>
                  {/* Section header — крупная строка с иконкой, фоном и top-border'ом */}
                  <tr>
                    <td
                      colSpan={4}
                      style={{
                        padding: si === 0 ? '8px 12px' : '20px 12px 8px',
                        background: 'color-mix(in srgb, var(--accent) 6%, var(--bg-secondary))',
                        borderTop:
                          si === 0
                            ? 'none'
                            : '2px solid color-mix(in srgb, var(--text-primary) 25%, transparent)',
                        borderBottom: '1px solid var(--border-color)',
                      }}
                    >
                      <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
                        <span
                          style={{
                            display: 'inline-flex',
                            alignItems: 'center',
                            justifyContent: 'center',
                            width: 28,
                            height: 28,
                            borderRadius: 6,
                            background: 'color-mix(in srgb, var(--accent) 18%, transparent)',
                            color: 'var(--accent)',
                            flexShrink: 0,
                          }}
                        >
                          <Icon size={16} strokeWidth={2} />
                        </span>
                        <span
                          style={{
                            fontSize: 'var(--fs-md)',
                            fontWeight: 800,
                            color: 'var(--text-primary)',
                            letterSpacing: '-0.005em',
                          }}
                        >
                          {t(section.title)}
                        </span>
                      </div>
                    </td>
                  </tr>
                  {/* Sub-rows — indented, label приглушённый, значения с tier-coloring */}
                  {section.rows.map(([label, free, basic, pro], ri) => (
                    <tr key={`${si}-${ri}`}>
                      <td style={subRowLabelStyle}>{t(label)}</td>
                      <td style={valueStyle(free, 'free')}>{t(free)}</td>
                      <td style={valueStyle(basic, 'basic')}>{t(basic)}</td>
                      <td style={valueStyle(pro, 'pro')}>{t(pro)}</td>
                    </tr>
                  ))}
                </React.Fragment>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}


/**
 * PaymentMethods — блок «Способы оплаты» внизу страницы тарифов.
 * Обязателен для эквайринга T-Bank: показываем только логотип Банка-эквайера
 * + ссылка на tbank.ru. Логотипы конкретных ПС (МИР/T-Pay/СБП) убраны —
 * юзер увидит все доступные варианты прямо на pay.tbank.ru.
 */
function PaymentMethods() {
  const { t } = useTranslation();
  return (
    <div
      className="mt-12 pt-8 border-t"
      style={{ borderColor: 'var(--border-color)' }}
    >
      <p
        className="text-center uppercase mb-5"
        style={{
          color: 'var(--text-muted)',
          fontSize: 'var(--fs-2xs)',
          letterSpacing: '0.32em',
          fontWeight: 700,
        }}
      >
        {t('Способы оплаты')}
      </p>

      {/* Логотип Банка-эквайера + ссылка на tbank.ru — обязательное требование */}
      <div className="flex flex-col items-center gap-2 text-center">
        <a
          href="https://tbank.ru"
          target="_blank"
          rel="noreferrer noopener"
          className="inline-flex items-center gap-2 transition-opacity hover:opacity-80"
          style={{ textDecoration: 'none' }}
          aria-label={t('Эквайринг от Т-Банка — перейти на tbank.ru')}
        >
          {/* T-Bank жёлтый щит-логотип */}
          <span
            className="inline-flex items-center justify-center font-bold"
            style={{
              width: 28,
              height: 28,
              background: '#FFDD2D',
              color: '#111',
              borderRadius: 4,
              fontSize: 16,
            }}
          >
            Т
          </span>
          <span
            className="font-semibold"
            style={{
              color: 'var(--text-primary)',
              fontSize: 'var(--fs-sm)',
            }}
          >
            {t('Эквайринг от Т-Банка')}
          </span>
        </a>
        <p
          className="text-xs"
          style={{ color: 'var(--text-muted)' }}
        >
          {t('Платежи защищены банком-эквайером по стандарту PCI DSS.')}{' '}
          <a
            href="https://tbank.ru"
            target="_blank"
            rel="noreferrer noopener"
            style={{ color: 'var(--accent)' }}
          >
            tbank.ru
          </a>
        </p>
      </div>
    </div>
  );
}
