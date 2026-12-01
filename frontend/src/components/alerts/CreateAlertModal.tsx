/**
 * CreateAlertModal — конструктор алертов + привязка Telegram.
 * Если Telegram не привязан → шаг «Подключить» (deep-link t.me/<bot>?start=,
 * poll статуса). Если привязан → конструктор:
 *   • для oi_move — мульти-выбор активов + уровень сигнала (ступени) → N алертов;
 *   • для price — один текущий актив + условие + порог в ₽ → 1 алерт.
 * Inline-styles + CSS-vars (как UpgradeModal — переживает portal/тему).
 */
import { useEffect, useMemo, useRef, useState, type CSSProperties } from 'react';
import { createPortal } from 'react-dom';
import { X, Check, ExternalLink, Info, Search } from 'lucide-react';
import {
    getTelegramStatus, createTelegramLink, createAlert, createAlertsBatch, getAlertContext,
    getIntradayAssets, getNotifySettings,
    type AlertCreatePayload, type AlertContext, type NotifySettings,
} from '../../services/api';
import InstrumentSearchModal from '../InstrumentSearchModal';
import { usePortalTheme } from '../../hooks/usePortalTheme';
import { t } from '../../i18n';
import { useAnalytics } from '../../contexts/AnalyticsContext';
import { useCurrentTier } from '../../contexts/TierFeaturesContext';

// Каналы доставки. E-mail пока за флагом (SMTP noreply настраивается — см. план):
// пилюля рендерится, но выбрать нельзя, пока EMAIL_CHANNEL_ENABLED=false.
type Channel = 'telegram' | 'site' | 'email';
const EMAIL_CHANNEL_ENABLED = false;

export interface AlertMetricOption {
    key: string;
    label: string;
    indicator: string;   // 'price' | 'oi_move' | 'oi_extreme'
    metric: string;      // 'close' | 'atr' | 'net'
    clgroup?: string;    // OI: 'FIZ' | 'YUR'
    ops: { value: string; label: string }[];
    unit?: string;       // '₽' | '×'
    defaultThreshold?: number;
    /** Если задан — вместо числового порога показываем селект периода; выбранное
     *  значение уходит в threshold (для oi_extreme это lookback-дни: 365/730/1095/1460/1825/0). */
    periodControl?: { value: string; label: string }[];
    hint?: string;
}

interface Props {
    indicator: string;
    asset: string;
    assetName?: string;
    metrics: AlertMetricOption[];
    onClose: () => void;
    /** Префилл при открытии из «+» на графике: метрика, порог и текущее значение
     *  серии (для «Сейчас: …»). */
    prefill?: { metricKey?: string; threshold?: number; currentLabel?: string };
}

const overlay: CSSProperties = {
    position: 'fixed', inset: 0, zIndex: 9999, background: 'rgba(0,0,0,0.5)',
    display: 'flex', alignItems: 'center', justifyContent: 'center', padding: 'var(--sp-4)',
};
// Спокойный вид (редизайн 2026-12-01): тонкие приглушённые рамки, без жёстких
// теней — ни у карточки, ни у выбранных кнопок. Единственный цветовой акцент —
// кнопка «Создать». color-mix даёт мягкие рамки в любой теме (в editorial
// --border-color — сплошной чёрный, для формы он слишком тяжёлый).
const softBorder = 'color-mix(in srgb, var(--text-primary) 18%, transparent)';
const softDivider = 'color-mix(in srgb, var(--text-primary) 9%, transparent)';
const segBg = 'color-mix(in srgb, var(--text-primary) 8%, transparent)';
const card: CSSProperties = {
    background: 'var(--bg-primary)', border: `1px solid ${softBorder}`,
    boxShadow: '0 16px 48px rgba(0,0,0,0.22)', borderRadius: 16, padding: 28,
    width: '100%', maxWidth: 440, maxHeight: '88vh', overflowY: 'auto',
    color: 'var(--text-primary)',
};
const labelText: CSSProperties = { fontSize: 13, fontWeight: 500, color: 'var(--text-secondary)' };
const field: CSSProperties = {
    width: '100%', height: 44, boxSizing: 'border-box', padding: '0 14px', borderRadius: 10,
    border: `1px solid ${softBorder}`, background: 'var(--bg-secondary)',
    color: 'var(--text-primary)', fontSize: 15,
};
const primaryBtn: CSSProperties = {
    width: '100%', height: 50, border: 'none', borderRadius: 12,
    background: 'var(--accent)', color: '#FFFFFF',
    cursor: 'pointer', fontWeight: 700, fontSize: 16, textAlign: 'center',
};
// Сегмент-переключатель: серая подложка, выбранный — «таблетка» цвета фона.
const segWrap = (cols: number): CSSProperties => ({
    display: 'grid', gridTemplateColumns: `repeat(${cols}, minmax(0, 1fr))`, gap: 4,
    padding: 4, background: segBg, borderRadius: 12,
});
const segBtn = (active: boolean): CSSProperties => ({
    height: 36, border: 'none', borderRadius: 9, cursor: 'pointer',
    background: active ? 'var(--bg-secondary)' : 'transparent',
    color: active ? 'var(--text-primary)' : 'var(--text-secondary)',
    fontSize: 14, fontWeight: active ? 600 : 500,
    display: 'flex', alignItems: 'center', justifyContent: 'center',
});

// Иконки условий для уровня (пересечение / вверх / вниз).
const OP_ICON: Record<string, 'both' | 'up' | 'down'> = {
    cross: 'both', cross_up: 'up', gt: 'up', cross_down: 'down', lt: 'down',
};
function OpIcon({ kind }: { kind: 'both' | 'up' | 'down' }) {
    const d = kind === 'both' ? 'M8 4v16M4 8l4-4 4 4M16 20V4M12 16l4 4 4-4'
        : kind === 'up' ? 'M12 20V4M6 10l6-6 6 6' : 'M12 4v16M6 14l6 6 6-6';
    return (
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2"
            strokeLinecap="round" strokeLinejoin="round" aria-hidden="true"><path d={d} /></svg>
    );
}
// Короткая подпись вкладки метрики: «Открытые позиции — число трейдеров» → «Число трейдеров».
const tabLabel = (label: string): string => {
    const tail = label.includes(' — ') ? label.split(' — ').slice(-1)[0] : label;
    return tail.charAt(0).toUpperCase() + tail.slice(1);
};

// Форматирование рублёвой цены для шапки «Сейчас: …» (1 234,5).
const fmtRub = (v: number): string =>
    v.toLocaleString('ru-RU', { maximumFractionDigits: 2 });

// Русское склонение: 1 алерт / 2 алерта / 5 алертов; 1 актив / 2 актива / 5 активов.
const plural = (n: number, one: string, few: string, many: string): string => {
    const m10 = n % 10, m100 = n % 100;
    if (m10 === 1 && m100 !== 11) return one;
    if (m10 >= 2 && m10 <= 4 && (m100 < 12 || m100 > 14)) return few;
    return many;
};
const alertsWord = (n: number) => t(plural(n, 'уведомление', 'уведомления', 'уведомлений'));
const assetsWord = (n: number) => t(plural(n, 'актив', 'актива', 'активов'));

// Уровни сигнала для oi_move — ступени множителя ATR (×). «Сильное» по умолчанию.
// freq — калибровка по частоте на ликвидных бумагах (см. блок-формулу ниже).
type SignalLevel = { key: string; label: string; mult: number; freq: string };
const SIGNAL_LEVELS: SignalLevel[] = [
    { key: 'notable', label: 'Заметное', mult: 2, freq: 'примерно раз в неделю' },
    { key: 'strong', label: 'Сильное', mult: 3, freq: 'раз в 2–3 недели' },
    { key: 'extreme', label: 'Экстремальное', mult: 5, freq: 'раз в 2 месяца' },
];

// Таймфрейм раннего срабатывания дневного сигнала. Один и тот же дневной сигнал,
// но net_сейчас берётся из последнего бара выбранного интервала: 5м / 1ч ловят
// дневной сдвиг раньше (доступны у ликвидных активов), 1д — публикация раз в день.
export type TfOption = { key: string; label: string };
export const TIMEFRAMES: TfOption[] = [
    { key: '5m', label: '5 мин' },
    { key: '1h', label: '1 час' },
    { key: '1d', label: '1 день' },
];

// Пилл выбора (уровень сигнала / таймфрейм тир-метрик). Выбранный — тёмная
// заливка, без «тени выбора» (её убрали в редизайне 2026-12-01).
const pill = (active: boolean): CSSProperties => ({
    display: 'flex', alignItems: 'center', gap: 10,
    padding: '8px 12px', borderRadius: 10, cursor: 'pointer',
    border: `1px solid ${active ? 'var(--text-primary)' : softBorder}`,
    background: active ? 'var(--text-primary)' : 'var(--bg-secondary)',
    color: active ? 'var(--bg-primary)' : 'var(--text-primary)',
    transition: 'background 0.12s',
    textAlign: 'left', width: '100%',
});

export default function CreateAlertModal({ indicator, asset, assetName, metrics, onClose, prefill }: Props) {
    // Тема ПАНЕЛИ, а не оболочки: модалка уходит порталом в body, вне .sb-panel
    // с её собственным data-theme, поэтому CSS-переменные брались бы от <html>.
    // Вне песочницы контекстная тема и корневая совпадают — хук молчит, и на
    // сайте оверлей остаётся ровно таким, каким был.
    const portalTheme = usePortalTheme();
    const [linked, setLinked] = useState<boolean | null>(null);  // null = загрузка
    const [linkUrl, setLinkUrl] = useState<string | null>(null);
    const [metricKey, setMetricKey] = useState(
        (prefill?.metricKey && metrics.some((m) => m.key === prefill.metricKey))
            ? prefill.metricKey
            : (metrics[0]?.key ?? ''),
    );
    const metric = metrics.find((m) => m.key === metricKey) ?? metrics[0];

    // ── Каналы доставки ─────────────────────────────────────────────────────
    // Дефолт из настроек юзера; до их загрузки — site (бесплатный, без привязки).
    const [channels, setChannels] = useState<Set<Channel>>(() => new Set<Channel>(['site']));
    const [settings, setSettings] = useState<NotifySettings | null>(null);
    const [settingsLoaded, setSettingsLoaded] = useState(false);
    const toggleChannel = (c: Channel) => setChannels((prev) => {
        const next = new Set(prev);
        if (next.has(c)) next.delete(c); else next.add(c);
        return next;
    });
    // Тир-UI (ступени множителя ATR / мульти-выбор активов / формула резкости)
    // включается для всех «во сколько раз больше обычного» метрик: движение
    // позиции (oi_move) И изменение числа участников (oi_participants). Признак —
    // unit «×». Цена (₽) остаётся на старой числовой-порог ветке.
    const isTierMetric =
        metric?.unit === '×' ||
        metric?.indicator === 'oi_move' ||
        metric?.indicator === 'oi_participants';

    // Period-метрика (oi_extreme): вместо числового порога — селект периода;
    // выбранное значение (дни) уходит в threshold.
    const isPeriodMetric = !!metric?.periodControl;
    const [period, setPeriod] = useState<string>(metric?.periodControl?.[0]?.value ?? '365');

    const [op, setOp] = useState(metric?.ops[0]?.value ?? 'cross');
    // price → числовой порог в ₽; oi_move → не используется (порог = множитель ступени).
    const [threshold, setThreshold] = useState<string>(
        prefill?.threshold != null
            ? String(Math.round(prefill.threshold * 100) / 100)
            : (metric?.defaultThreshold != null ? String(metric.defaultThreshold) : ''),
    );
    const [mode, setMode] = useState<'once' | 'repeat'>('once');
    const [context, setContext] = useState<AlertContext | null>(null);
    const [busy, setBusy] = useState(false);
    const [msg, setMsg] = useState<{ type: 'ok' | 'err'; text: string } | null>(null);
    const [created, setCreated] = useState(false);
    const [createdCount, setCreatedCount] = useState(0);
    const { track } = useAnalytics();
    // Когда нажали «подключить» — чтобы измерить длительность перехода в бот.
    const linkStartedAtRef = useRef<number | null>(null);
    useEffect(() => { track('alert_modal_open', { indicator, asset }); }, [indicator, asset, track]);

    // ── Мульти-выбор активов (только oi_move) ───────────────────────────────
    // Выбранные активы как map sectype→name; по умолчанию — текущий актив.
    const [selected, setSelected] = useState<Record<string, string>>(
        () => ({ [asset]: assetName || asset }),
    );
    const [pickerOpen, setPickerOpen] = useState(false);

    // ── Уровень сигнала (только oi_move) ────────────────────────────────────
    const [levelKey, setLevelKey] = useState('strong');       // default «Сильное»
    const [customMult, setCustomMult] = useState('');          // ввод для «Своё значение»
    const isCustomLevel = levelKey === 'custom';
    const activeLevel = SIGNAL_LEVELS.find((l) => l.key === levelKey);

    // ── Таймфрейм раннего срабатывания (тир-метрика) ────────────────────────
    // Дефолт '1d'. Внутридневные ('5m'/'1h') доступны только у ликвидных активов
    // (есть в intradaySet). Набор грузим один раз — как в InstrumentSearchModal.
    const [timeframe, setTimeframe] = useState('1d');
    const [intradaySet, setIntradaySet] = useState<Set<string>>(new Set());
    useEffect(() => {
        let cancelled = false;
        getIntradayAssets()
            .then((list) => { if (!cancelled) setIntradaySet(new Set(list)); })
            .catch(() => { /* пустой набор — внутридневные пиллы недоступны */ });
        return () => { cancelled = true; };
    }, []);

    useEffect(() => {
        getTelegramStatus().then((s) => setLinked(s.linked)).catch(() => setLinked(false));
    }, []);

    // Настройки доставки: дефолт-каналы юзера + доступность e-mail. Задаём стартовый
    // набор каналов один раз (после загрузки), если пользователь ещё не трогал.
    useEffect(() => {
        let cancelled = false;
        getNotifySettings()
            .then((s) => {
                if (cancelled) return;
                setSettings(s);
                const init = (s.default_channels || []).filter(
                    (c): c is Channel => c === 'telegram' || c === 'site'
                        || (c === 'email' && EMAIL_CHANNEL_ENABLED && s.email_available),
                );
                setChannels(new Set<Channel>(init.length ? init : ['site']));
                setSettingsLoaded(true);
            })
            .catch(() => { if (!cancelled) setSettingsLoaded(true); });
        return () => { cancelled = true; };
    }, []);

    // Контекст (свежая цена + intraday-доступность) — грузим когда форма доступна
    // (Telegram привязан). clgroup нужен для oi-метрик; берём из выбранной метрики,
    // иначе дефолт FIZ. Перезапрашиваем при смене актива/clgroup.
    const ctxClgroup = metric?.clgroup ?? 'FIZ';
    useEffect(() => {
        let cancelled = false;
        getAlertContext(indicator, asset, ctxClgroup)
            .then((c) => { if (!cancelled) setContext(c); })
            .catch(() => { if (!cancelled) setContext(null); });
        return () => { cancelled = true; };
    }, [linked, indicator, asset, ctxClgroup]);

    const price = context?.price;
    const hasPrice = price?.value != null;

    // смена метрики → сброс условия + дефолтного порога. НО на маунте НЕ трогаем:
    // иначе стёрли бы префилл-уровень из «+» на графике (баг «значение не доехало»).
    const metricInitDone = useRef(false);
    useEffect(() => {
        if (!metric) return;
        if (!metricInitDone.current) { metricInitDone.current = true; return; }
        setOp(metric.ops[0]?.value ?? 'cross');
        setThreshold(metric.defaultThreshold != null ? String(metric.defaultThreshold) : '');
        setPeriod(metric.periodControl?.[0]?.value ?? '365');
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [metricKey]);

    // poll статуса после генерации ссылки (юзер жмёт Start в боте)
    useEffect(() => {
        if (!linkUrl || linked) return;
        const t = setInterval(async () => {
            try {
                const s = await getTelegramStatus();
                if (s.linked) {
                    // Сколько секунд занял переход в бот и обратно: быстрый
                    // успех и долгий — разные истории, и лечатся по-разному.
                    track('tg_linked', {
                        from: 'alert_modal',
                        sec: linkStartedAtRef.current
                            ? Math.round((Date.now() - linkStartedAtRef.current) / 1000) : undefined,
                    });
                    setLinked(true); clearInterval(t);
                }
            } catch { /* ignore */ }
        }, 3000);
        return () => clearInterval(t);
    }, [linkUrl, linked]);

    const handleConnect = async () => {
        setBusy(true); setMsg(null);
        try {
            const { deep_link } = await createTelegramLink();
            track('tg_link_click', { from: 'alert_modal' });
            linkStartedAtRef.current = Date.now();
            setLinkUrl(deep_link);
            window.open(deep_link, '_blank');
        } catch (e) {
            setMsg({ type: 'err', text: (e as Error).message });
        } finally { setBusy(false); }
    };

    // ── Выбор активов (oi_move) ─────────────────────────────────────────────
    const selectedList = useMemo(
        () => Object.entries(selected).map(([sectype, name]) => ({ sectype, name })),
        [selected],
    );
    const selectedSectypes = useMemo(() => Object.keys(selected), [selected]);

    // Есть ли среди выбранных хотя бы один ликвидный (внутридневной) актив —
    // от этого зависит, доступны ли пиллы «5 мин»/«1 час».
    // Бесплатный тариф видит позиции с задержкой в день — ранних (5 мин / 1 час)
    // срабатываний у него нет (бэкенд всё равно сведёт к дневному).
    const tier = useCurrentTier();
    const intradayByTier = tier !== 'free' && tier !== 'guest';
    const hasIntradaySelected = useMemo(
        () => intradayByTier && selectedSectypes.some((s) => intradaySet.has(s)),
        [intradayByTier, selectedSectypes, intradaySet],
    );

    // Если внутридневные стали недоступны (все выбранные — дневные-only), а был
    // выбран 5м/1ч — откатываем на 1д, чтобы не отправить недоступный таймфрейм.
    useEffect(() => {
        if (!hasIntradaySelected && timeframe !== '1d') setTimeframe('1d');
    }, [hasIntradaySelected, timeframe]);

    const toggleAsset = (sectype: string, name: string) => {
        setSelected((prev) => {
            if (prev[sectype]) {
                const next = { ...prev };
                delete next[sectype];
                return next;
            }
            return { ...prev, [sectype]: name };
        });
    };

    // Множитель ступени для oi_move (числовое значение порога).
    const resolvedMult = (): number | null => {
        if (isCustomLevel) {
            const v = parseFloat(customMult.replace(',', '.'));
            return Number.isNaN(v) ? null : v;
        }
        return activeLevel?.mult ?? null;
    };

    const channelsArr = useMemo(() => Array.from(channels), [channels]);
    // Telegram выбран, но не привязан → создать нельзя (доставить некуда по этому
    // каналу). Site/email покрывают — тогда Telegram не обязателен.
    const needsTelegramLink = channels.has('telegram') && linked === false;

    const handleCreate = async () => {
        if (!metric) return;
        if (channelsArr.length === 0) { setMsg({ type: 'err', text: t('Выберите хотя бы один канал доставки') }); return; }
        if (needsTelegramLink) { setMsg({ type: 'err', text: t('Подключите Telegram или уберите этот канал') }); return; }

        // ── oi_extreme: один актив, порог = период (дни) ─────────────────────
        if (isPeriodMetric) {
            setBusy(true); setMsg(null);
            try {
                const payload: AlertCreatePayload = {
                    indicator: metric.indicator, asset, asset_name: assetName,
                    metric: metric.metric, clgroup: metric.clgroup ?? null,
                    op, threshold: Number(period), mode, channels: channelsArr,
                    ...(mode === 'repeat' ? { cooldown_hours: 24 } : {}),
                };
                await createAlert(payload);
                track('alert_created', { indicator, metric: metric.metric, mode, n: 1 });
                setCreatedCount(1);
                setCreated(true);
            } catch (e) {
                setMsg({ type: 'err', text: (e as Error).message });
            } finally { setBusy(false); }
            return;
        }

        // ── price: один актив, числовой порог в ₽ (старое поведение) ─────────
        if (!isTierMetric) {
            const th = parseFloat(threshold.replace(',', '.'));
            if (Number.isNaN(th)) { setMsg({ type: 'err', text: t('Введите числовой порог') }); return; }
            setBusy(true); setMsg(null);
            try {
                const payload: AlertCreatePayload = {
                    indicator: metric.indicator, asset, asset_name: assetName,
                    metric: metric.metric, clgroup: metric.clgroup ?? null,
                    op, threshold: th, mode, channels: channelsArr,
                    ...(mode === 'repeat' ? { cooldown_hours: 24 } : {}),
                };
                await createAlert(payload);
                track('alert_created', { indicator, metric: metric.metric, mode, n: 1 });
                setCreatedCount(1);
                setCreated(true);
            } catch (e) {
                setMsg({ type: 'err', text: (e as Error).message });
            } finally { setBusy(false); }
            return;
        }

        // ── тир-метрика: N активов × ступень → N алертов ─────────────────────
        // clgroup уходит как есть (ALL/FIZ/YUR) — payload строится из полей метрики.
        const mult = resolvedMult();
        if (mult == null || mult <= 0) { setMsg({ type: 'err', text: t('Укажите множитель уровня') }); return; }
        if (selectedList.length === 0) { setMsg({ type: 'err', text: t('Выберите хотя бы один актив') }); return; }
        const oiOp = metric.ops[0]?.value ?? 'gt';
        setBusy(true); setMsg(null);
        // ОДИН batch-запрос на всю группу — иначе N параллельных POST'ов бьются
        // о nginx rate-limit (burst=20) и часть падает с 503. Квота на бэке
        // проверяется один раз, ошибки по активам возвращаются списком.
        try {
            const payloads: AlertCreatePayload[] = selectedList.map((a) => ({
                indicator: metric.indicator, asset: a.sectype, asset_name: a.name,
                metric: metric.metric, clgroup: metric.clgroup ?? null,
                op: oiOp, threshold: mult, mode, channels: channelsArr,
                // Внутридневной таймфрейм — только ликвидным активам; дневным-only
                // всегда '1d', даже если в селекторе выбран 5м/1ч.
                timeframe: (intradaySet.has(a.sectype) && timeframe !== '1d') ? timeframe : '1d',
                ...(mode === 'repeat' ? { cooldown_hours: 24 } : {}),
            }));
            const res = await createAlertsBatch(payloads);
            if (res.created > 0) {
                track('alert_created', { indicator, metric: metric.metric, mode, n: res.created });
                setCreatedCount(res.created);
                setCreated(true);
                const notes: string[] = [];
                if (res.skipped > 0) notes.push(t('{{n}} уже были', { n: res.skipped }));
                if (res.errors.length) notes.push(t('не удалось {{n}}: {{err}}', { n: res.errors.length, err: res.errors[0] }));
                if (notes.length) setMsg({ type: 'err', text: notes.join('; ') });
            } else if (res.skipped > 0) {
                setMsg({ type: 'ok', text: t('Эти уведомления уже созданы') });
            } else {
                setMsg({ type: 'err', text: res.errors[0] || t('Не удалось создать уведомления') });
            }
        } catch (e) {
            setMsg({ type: 'err', text: (e as Error).message });
        } finally {
            setBusy(false);
        }
    };

    // «Сейчас» у поля уровня: из «+» на графике (только для той метрики, с которой
    // открыли) или свежая цена для ценовой метрики.
    const currentLabel = prefill?.currentLabel && metric?.key === prefill.metricKey
        ? prefill.currentLabel
        : (hasPrice && metric?.indicator === 'price' ? `${fmtRub(price!.value!)} ₽` : null);
    // Условие кнопками-стрелками, если у метрики только пересечение/выше/ниже;
    // иначе — обычный выпадающий список.
    const iconOps = !!metric && metric.ops.length > 1 && metric.ops.every((o) => o.value in OP_ICON);
    const opLabel = metric?.ops.find((o) => o.value === op)?.label ?? '';
    // Метрики вкладками, если их 2–3 (как линии на графике), иначе — список.
    const metricTabs = metrics.length >= 2 && metrics.length <= 3;

    // Портал в document.body: иначе fixed-overlay (z 9999) проваливается под
    // sticky-шапку (z 50) из-за stacking-контекста родителя (transform/анимация
    // на странице) → верхний край модалки прятался под шапкой. Портал выносит
    // оверлей из контекста, и z честно перекрывает шапку.
    return createPortal(
        <div {...portalTheme} style={{ ...overlay, ...portalTheme.style }} onClick={onClose}>
            <div style={card} onClick={(e) => e.stopPropagation()} role="dialog" aria-modal="true" aria-labelledby="cam-title">
                <div style={{ display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between', gap: 12, marginBottom: 20 }}>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: 4, minWidth: 0 }}>
                        <h2 id="cam-title" style={{ margin: 0, fontSize: 20, fontWeight: 700, lineHeight: 1.2 }}>{t('Уведомление')}</h2>
                        {!isTierMetric && (
                            <div style={{ fontSize: 14, color: 'var(--text-secondary)' }}>{assetName || asset}</div>
                        )}
                    </div>
                    <button type="button" onClick={onClose} aria-label={t('Закрыть')} style={{ color: 'var(--text-secondary)', width: 36, height: 36, border: 'none', background: 'transparent', borderRadius: 8, display: 'inline-flex', alignItems: 'center', justifyContent: 'center', cursor: 'pointer', flex: 'none' }}><X size={18} /></button>
                </div>

                {created ? (
                    <div style={{ textAlign: 'center', padding: '12px 0' }}>
                        <Check size={40} style={{ color: 'var(--accent)', margin: '0 auto 8px', display: 'block' }} />
                        <div style={{ fontWeight: 600, marginBottom: 4 }}>
                            {createdCount > 1
                                ? t('{{n}} {{word}} создано', { n: createdCount, word: alertsWord(createdCount) })
                                : t('Уведомление создано')}
                        </div>
                        <div style={{ color: 'var(--text-secondary)', fontSize: 'var(--fs-sm)', marginBottom: 16 }}>
                            {createdCount > 1 ? t('Уведомления придут') : t('Уведомление придёт')}{' '}
                            {[
                                channels.has('telegram') && t('в Telegram'),
                                channels.has('site') && t('на сайт'),
                                channels.has('email') && t('на e-mail'),
                            ].filter(Boolean).join(t(' и ')) || t('на сайт')}.
                        </div>
                        <button type="button" onClick={onClose} style={{ ...primaryBtn, width: 'auto', padding: '0 28px', margin: '0 auto', display: 'inline-block' }}>{t('Готово')}</button>
                    </div>
                ) : linked === null || !settingsLoaded ? (
                    <div style={{ color: 'var(--text-secondary)', textAlign: 'center', padding: '20px 0' }}>{t('Загрузка…')}</div>
                ) : (
                    <div style={{ display: 'flex', flexDirection: 'column', gap: 20 }}>
                        {/* ── ВЫБОР АКТИВОВ (тир-метрика) — всегда первым в форме ── */}
                        {isTierMetric && (
                            <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                                <div style={labelText}>{t('Активы')}</div>
                                <button
                                    type="button"
                                    onClick={() => setPickerOpen(true)}
                                    style={{ ...field, display: 'flex', alignItems: 'center', justifyContent: 'center', gap: 8, fontWeight: 600, cursor: 'pointer' }}
                                >
                                    <Search size={18} /> {t('Выбрать активы')}
                                </button>
                                <div style={{ fontSize: 13, color: 'var(--text-secondary)' }}>
                                    {t('Выбрано:')}{' '}
                                    <b style={{ color: 'var(--text-primary)' }}>
                                        {selectedList.length} {assetsWord(selectedList.length)}
                                    </b>
                                </div>
                            </div>
                        )}

                        {/* ── МЕТРИКА: вкладки (2–3, как линии графика) или список ── */}
                        {metricTabs ? (
                            <div role="tablist" style={{ display: 'flex', gap: 24, borderBottom: `1px solid ${softBorder}` }}>
                                {metrics.map((m) => {
                                    const on = m.key === metricKey;
                                    return (
                                        <button key={m.key} type="button" role="tab" aria-selected={on}
                                            onClick={() => setMetricKey(m.key)}
                                            style={{
                                                height: 40, border: 'none', background: 'transparent', padding: 0, cursor: 'pointer',
                                                fontSize: 15, fontWeight: on ? 600 : 500,
                                                color: on ? 'var(--text-primary)' : 'var(--text-secondary)',
                                                borderBottom: `2px solid ${on ? 'var(--text-primary)' : 'transparent'}`, marginBottom: -1,
                                            }}
                                        >{tabLabel(m.label)}</button>
                                    );
                                })}
                            </div>
                        ) : metrics.length > 3 && (
                            <label style={{ display: 'flex', flexDirection: 'column', gap: 6, ...labelText }}>{t('Что отслеживать')}
                                <select value={metricKey} onChange={(e) => setMetricKey(e.target.value)} style={field}>
                                    {metrics.map((m) => <option key={m.key} value={m.key}>{m.label}</option>)}
                                </select>
                            </label>
                        )}

                        {/* ── УРОВЕНЬ СИГНАЛА (тир-метрика) / ПЕРИОД / УСЛОВИЕ+УРОВЕНЬ ─ */}
                        {isTierMetric ? (
                            <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                                <div style={labelText}>{t('Уровень сигнала')}</div>
                                <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                                    {SIGNAL_LEVELS.map((l) => {
                                        const checked = levelKey === l.key;
                                        return (
                                            <button key={l.key} type="button" onClick={() => setLevelKey(l.key)} style={pill(checked)}>
                                                <span style={{ display: 'flex', flexDirection: 'column', minWidth: 0 }}>
                                                    <span style={{ fontSize: 'var(--fs-sm)', fontWeight: 700 }}>
                                                        {t(l.label)}
                                                        <span style={{ fontWeight: 600, opacity: 0.85 }}> · {l.mult}×</span>
                                                    </span>
                                                    <span style={{ fontSize: 'var(--fs-xs)', opacity: 0.75 }}>{t(l.freq)}</span>
                                                </span>
                                            </button>
                                        );
                                    })}
                                    {/* Своё значение — пилл + числовой ввод × раскрывается при выборе */}
                                    <button type="button" onClick={() => setLevelKey('custom')} style={pill(isCustomLevel)}>
                                        <span style={{ fontSize: 'var(--fs-sm)', fontWeight: 700 }}>{t('Своё значение')}</span>
                                        {isCustomLevel && (
                                            <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4, marginLeft: 'auto' }}>
                                                <input
                                                    type="text" inputMode="decimal" value={customMult}
                                                    onChange={(e) => { setCustomMult(e.target.value); setLevelKey('custom'); }}
                                                    onClick={(e) => { e.stopPropagation(); setLevelKey('custom'); }}
                                                    placeholder="4"
                                                    style={{ ...field, width: 64, height: 32, padding: '0 8px', textAlign: 'right' }}
                                                />
                                                <span style={{ fontSize: 'var(--fs-sm)' }}>×</span>
                                            </span>
                                        )}
                                    </button>
                                </div>
                            </div>
                        ) : isPeriodMetric ? (
                            <>
                                <label style={{ display: 'flex', flexDirection: 'column', gap: 6, ...labelText }}>{t('Условие')}
                                    <select value={op} onChange={(e) => setOp(e.target.value)} style={field}>
                                        {metric?.ops.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                                    </select>
                                </label>
                                <label style={{ display: 'flex', flexDirection: 'column', gap: 6, ...labelText }}>{t('Период')}
                                    <select value={period} onChange={(e) => setPeriod(e.target.value)} style={field}>
                                        {metric?.periodControl?.map((p) => <option key={p.value} value={p.value}>{p.label}</option>)}
                                    </select>
                                </label>
                            </>
                        ) : (
                            <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                                <div style={{ display: 'flex', alignItems: 'baseline', justifyContent: 'space-between', gap: 8 }}>
                                    <label htmlFor="cam-level" style={labelText}>{t('Уровень')}</label>
                                    {currentLabel && (
                                        <span style={{ fontSize: 13, color: 'var(--text-secondary)' }}>
                                            {t('сейчас')} <b style={{ color: 'var(--text-primary)', fontWeight: 600 }}>{currentLabel}</b>
                                        </span>
                                    )}
                                </div>
                                <div style={{ display: 'flex', gap: 8 }}>
                                    {iconOps ? (
                                        <div role="radiogroup" aria-label={t('Условие')}
                                            style={{ ...segWrap(metric!.ops.length), gap: 2, padding: 3, borderRadius: 10, width: 46 * metric!.ops.length, flex: 'none' }}>
                                            {metric!.ops.map((o) => {
                                                const on = op === o.value;
                                                return (
                                                    <button key={o.value} type="button" role="radio" aria-checked={on}
                                                        aria-label={o.label} title={o.label}
                                                        onClick={() => setOp(o.value)}
                                                        style={{ ...segBtn(on), height: 42, borderRadius: 8 }}>
                                                        <OpIcon kind={OP_ICON[o.value]} />
                                                    </button>
                                                );
                                            })}
                                        </div>
                                    ) : (
                                        <select value={op} onChange={(e) => setOp(e.target.value)} aria-label={t('Условие')}
                                            style={{ ...field, height: 48, width: 'auto', flex: '0 1 50%' }}>
                                            {metric?.ops.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                                        </select>
                                    )}
                                    <div style={{
                                        flex: '1 1 auto', minWidth: 0, height: 48, boxSizing: 'border-box', display: 'flex', alignItems: 'center', gap: 8,
                                        border: '1.5px solid var(--text-primary)', background: 'var(--bg-secondary)', borderRadius: 10, padding: '0 14px',
                                    }}>
                                        <input id="cam-level" type="text" inputMode="decimal" value={threshold}
                                            onChange={(e) => setThreshold(e.target.value)}
                                            placeholder={
                                                metric?.indicator === 'price' && hasPrice ? fmtRub(price!.value!)
                                                    : metric?.unit === 'σ' ? '2.5' : '0'
                                            }
                                            style={{ flex: 1, minWidth: 0, border: 'none', outline: 'none', background: 'transparent', color: 'var(--text-primary)', fontSize: 17, fontWeight: 600, padding: 0 }} />
                                        {metric?.unit && <span style={{ fontSize: 13, color: 'var(--text-secondary)', flex: 'none' }}>{metric.unit}</span>}
                                    </div>
                                </div>
                                {iconOps && opLabel && (
                                    <span style={{ fontSize: 13, color: 'var(--text-secondary)' }}>{opLabel}</span>
                                )}
                            </div>
                        )}

                        {/* ── ТАЙМФРЕЙМ (тир-метрика) — когда проверять сигнал ── */}
                        {isTierMetric && (
                            <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                                <div style={labelText}>{t('Когда проверять')}</div>
                                <div style={segWrap(TIMEFRAMES.length)}>
                                    {TIMEFRAMES.map((tf) => {
                                        const intraday = tf.key !== '1d';
                                        const disabled = intraday && !hasIntradaySelected;
                                        return (
                                            <button key={tf.key} type="button" disabled={disabled}
                                                onClick={() => { if (!disabled) setTimeframe(tf.key); }}
                                                style={{ ...segBtn(timeframe === tf.key), ...(disabled ? { opacity: 0.45, cursor: 'not-allowed' } : {}) }}
                                            >{t(tf.label)}</button>
                                        );
                                    })}
                                </div>
                                <div style={{ fontSize: 'var(--fs-2xs)', color: 'var(--text-secondary)', lineHeight: 1.4 }}>
                                    {intradayByTier
                                        ? t('5 мин и 1 час ловят дневной сдвиг раньше — доступны у ликвидных активов (с бейджем). У остальных всегда раз в день.')
                                        : t('5 мин и 1 час — на тарифе Basic и Pro. На бесплатном уведомления приходят по данным с задержкой в день.')}
                                </div>
                            </div>
                        )}

                        {/* ── КАК ЧАСТО ─────────────────────────────────────────── */}
                        <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                            <div style={labelText}>{t('Как часто')}</div>
                            <div role="radiogroup" aria-label={t('Как часто')} style={segWrap(2)}>
                                {([
                                    { value: 'once', label: 'Один раз' },
                                    { value: 'repeat', label: 'Каждый раз' },
                                ] as const).map((m) => (
                                    <button key={m.value} type="button" role="radio" aria-checked={mode === m.value}
                                        onClick={() => setMode(m.value)} style={segBtn(mode === m.value)}>
                                        {t(m.label)}
                                    </button>
                                ))}
                            </div>
                        </div>

                        {/* ── КУДА ПРИСЛАТЬ ─────────────────────────────────────── */}
                        <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
                            <div style={labelText}>{t('Куда прислать')}</div>
                            <div style={{ display: 'flex', flexDirection: 'column', border: `1px solid ${softBorder}`, borderRadius: 10, background: 'var(--bg-secondary)' }}>
                                {([
                                    { key: 'telegram' as Channel, label: 'Telegram', show: true },
                                    { key: 'site' as Channel, label: 'На сайте', show: true },
                                    { key: 'email' as Channel, label: 'E-mail', show: EMAIL_CHANNEL_ENABLED && !!settings?.email_available },
                                ]).filter((c) => c.show).map((c, i) => (
                                    <label key={c.key} style={{
                                        display: 'flex', alignItems: 'center', gap: 12, padding: '0 14px', minHeight: 48,
                                        fontSize: 15, fontWeight: 500, cursor: 'pointer',
                                        borderTop: i > 0 ? `1px solid ${softDivider}` : 'none',
                                    }}>
                                        <input type="checkbox" checked={channels.has(c.key)} onChange={() => toggleChannel(c.key)}
                                            style={{ width: 18, height: 18, margin: 0, accentColor: 'var(--text-primary)', flex: 'none' }} />
                                        <span style={{ flexGrow: 1 }}>{t(c.label)}</span>
                                        {/* Telegram не привязан → подключение прямо в строке */}
                                        {c.key === 'telegram' && linked === false && (
                                            linkUrl ? (
                                                <a href={linkUrl} target="_blank" rel="noreferrer"
                                                    style={{ fontSize: 14, fontWeight: 600, color: 'var(--text-primary)', textUnderlineOffset: 3, display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                                                    {t('Открыть бота')} <ExternalLink size={14} />
                                                </a>
                                            ) : (
                                                <button type="button" disabled={busy}
                                                    onClick={(e) => { e.preventDefault(); handleConnect(); }}
                                                    style={{ border: 'none', background: 'transparent', padding: 0, cursor: 'pointer', fontSize: 14, fontWeight: 600, color: 'var(--text-primary)', textDecoration: 'underline', textUnderlineOffset: 3 }}>
                                                    {t('Подключить')}
                                                </button>
                                            )
                                        )}
                                    </label>
                                ))}
                            </div>
                            {channels.has('telegram') && linked === false && linkUrl && (
                                <div style={{ fontSize: 13, color: 'var(--text-secondary)' }}>{t('Нажмите Start в боте — статус обновится сам')}</div>
                            )}
                        </div>

                        {/* ── ТЕКСТ ФОРМУЛЫ (тир-метрика) ─────────────────────── */}
                        {isTierMetric && (
                            <div style={{
                                borderTop: `1px solid ${softDivider}`, paddingTop: 12,
                                fontSize: 'var(--fs-xs)', color: 'var(--text-secondary)', lineHeight: 1.5,
                            }}>
                                <div style={{ fontWeight: 700, color: 'var(--text-primary)', marginBottom: 4 }}>
                                    {t('Как считается резкость')}
                                </div>
                                {t('Берётся отслеживаемая величина и её изменение за день. Это изменение делится на средний дневной шаг за последние 14 торговых дней. Получается «во сколько раз сегодняшнее движение больше обычного»: 1 — обычный день, 3 — втрое сильнее обычного. Уровни откалиброваны по частоте на ликвидных бумагах: «Заметное» случается примерно раз в неделю, «Сильное» — раз в две-три недели, «Экстремальное» — раз в два месяца. Уведомление описывает само движение, а не прогноз цены.')}
                            </div>
                        )}

                        {/* Цена без внутридневных данных — проверка раз в день */}
                        {metric?.indicator === 'price' && context && price?.intraday === false && (
                            <div style={{ display: 'flex', alignItems: 'flex-start', gap: 8, fontSize: 13, lineHeight: 1.4, color: 'var(--text-secondary)' }}>
                                <Info size={16} style={{ flex: '0 0 auto', marginTop: 1 }} />
                                <span>{t('У этого актива нет внутридневных данных — проверка раз в день после закрытия.')}</span>
                            </div>
                        )}

                        {/* Сводка для тир-метрики: N актив(ов) × <уровень> = N алертов */}
                        {isTierMetric && (
                            <div style={{ fontSize: 'var(--fs-xs)', color: 'var(--text-secondary)' }}>
                                <b style={{ color: 'var(--text-primary)' }}>{selectedList.length}</b> {assetsWord(selectedList.length)}
                                {' × '}
                                <b style={{ color: 'var(--text-primary)' }}>
                                    {isCustomLevel ? `${customMult || '—'}×` : t(activeLevel?.label ?? '')}
                                </b>
                                {' = '}
                                <b style={{ color: 'var(--text-primary)' }}>{selectedList.length}</b> {alertsWord(selectedList.length)}
                            </div>
                        )}

                        <button
                            type="button"
                            disabled={busy || channels.size === 0 || needsTelegramLink || (isTierMetric && selectedList.length === 0)}
                            onClick={handleCreate}
                            style={{ ...primaryBtn, opacity: (channels.size === 0 || needsTelegramLink) ? 0.5 : 1, cursor: (channels.size === 0 || needsTelegramLink) ? 'not-allowed' : 'pointer' }}
                        >
                            {busy
                                ? t('Создаём…')
                                : isTierMetric
                                    ? t('Создать {{n}} {{word}}', { n: selectedList.length, word: alertsWord(selectedList.length) })
                                    : t('Создать уведомление')}
                        </button>
                    </div>
                )}

                {msg && (
                    <div style={{ marginTop: 12, fontSize: 'var(--fs-sm)', color: msg.type === 'ok' ? 'var(--accent)' : 'var(--funds-flow-negative, #FF7A5C)' }}>
                        {msg.text}
                    </div>
                )}
            </div>

            {/* Мульти-выбор активов поверх конструктора. InstrumentSearchModal —
                fixed inset-0 z-50; оборачиваем в слой с z выше нашего overlay
                (9999), чтобы пикер был сверху. stopPropagation — клик внутри не
                закрывает конструктор. */}
            {pickerOpen && (
                <div
                    style={{ position: 'fixed', inset: 0, zIndex: 10000 }}
                    onClick={(e) => e.stopPropagation()}
                >
                    <InstrumentSearchModal
                        indicator="open_interest"
                        filterType="futures"
                        multiSelect
                        selectedSectypes={selectedSectypes}
                        onToggleSelect={toggleAsset}
                        onClearAll={() => setSelected({})}
                        onDone={() => setPickerOpen(false)}
                        onSelect={() => { /* multiSelect: не используется */ }}
                        onClose={() => setPickerOpen(false)}
                    />
                </div>
            )}
        </div>,
        document.body,
    );
}
