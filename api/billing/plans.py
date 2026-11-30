"""
Справочник тарифных планов. Источник истины для цен и периодов.

Структура:
  tier      — уровень ("free" / "basic" / "pro" / "premium") — для иерархии доступа
  plan      — период ("monthly" / "yearly") — для расчёта commission-фри периодов
  plan_id   — уникальная связка "{tier}_{plan}" (напр. "pro_monthly")

Frontend берёт отсюда же цены через GET /api/billing/plans.
Меняется цена? → правишь здесь, фронт подхватывает автоматически.
"""
import os
from dataclasses import dataclass


# Уровни доступа (tier). Каждый следующий включает всё предыдущее.
# Используется в api/billing/tiers.py для проверок вида "пользователь >= pro".
#
# Premium убран 2026-05-20 — спецификация тарифов сжата до 3 уровней
# (Free / Basic / Pro). Все бывшие Premium фичи перенесены в Pro.
#
# channel (2026-11-29) — только закрытый Telegram-канал, сайт на уровне Free.
# Уровень дробный, между free и basic: так биллинг сам считает переход
# channel → basic апгрейдом, а basic → channel переходом вниз. users.role у
# такого подписчика остаётся 'free' (sync_user_role), гейты сайта его не видят.
TIER_LEVELS: dict[str, float] = {
    "guest": 0,     # не залогинен
    "free": 1,      # залогинен без подписки
    "channel": 1.5,
    "basic": 2,
    "pro": 3,
    "admin": 99,    # роль из users.role — обходит все проверки
}


@dataclass(frozen=True)
class Plan:
    """Конкретная SKU — комбинация tier + period."""
    plan_id: str              # 'basic_monthly' / 'pro_yearly' / ...
    tier: str                 # 'basic' / 'pro' / 'premium'
    period: str               # 'monthly' / 'yearly'
    title: str                # "Pro — месяц"
    description: str
    amount: float             # сумма в рублях
    duration_days: int        # 30 / 365
    badge: str | None = None  # "Скидка 17%" / "Самое популярное" / None


# Базовые цены (месячные). Годовые = 9.6×месячных (экономия 20%).
#
# Финальные цены из спецификации тарифов 2026-05-20:
#   Basic — основной платный, realtime, почти весь функционал
#   Pro   — полный функционал + API + Excel/CSV + TradingView/Т-терминал
# Цена basic env-управляема для прод-тестов рекуррента (списание малой суммой
# вместо 2900₽). По умолчанию 2900 → поведение прода без изменений. Для теста:
# BASIC_MONTHLY_OVERRIDE=30 в .env api И orchestrator → recreate. Откат — убрать
# env (без деплоя). Затрагивает цену в /plans, checkout и конверсию триала.
BASIC_MONTHLY = float(os.getenv("BASIC_MONTHLY_OVERRIDE") or 2900.00)
PRO_MONTHLY = 5900.00

# Тариф «Канал» (решение владельца 2026-11-29): 1900 ₽ в месяц, на год 1490 ₽ в
# месяц. Скидка годовой ≈22%, не стандартные 20% из _make_pair, поэтому пара
# задана явно.
CHANNEL_MONTHLY = 1900.00
CHANNEL_YEARLY = 17880.00

# Тарифы с доступом в закрытый Telegram-канал (бот @FrameDataPayBot пускает и
# удаляет по этому списку, signals/pay_bot.py).
CHANNEL_ACCESS_TIERS = ("channel", "basic", "pro")
# Тариф «Канал» ещё проектируется (2026-11-30): на сайте не показываем и не продаём.
# Доступ в канал по Basic/Pro работает. Включить: PLAN_CHANNEL_ON_SALE=1.
CHANNEL_ON_SALE = os.getenv("PLAN_CHANNEL_ON_SALE", "0") == "1"
# Тарифы, которые дают доступ к сайту (users.role). channel сюда не входит.
SITE_TIERS = ("basic", "pro")


# === Бесплатный пробный период (free trial) ===
# Длительность по tier'ам (решение session 2026-06-23): Basic 14 дней, Pro 7.
TRIAL_DAYS: dict[str, int] = {
    "basic": 14,
    "pro": 7,
}

# Привязочный платёж для получения rebill_id (T-Bank выдаёт RebillId только при
# реальном CONFIRMED-платеже с Recurrent='Y'; возвращаем сразу после привязки).
TRIAL_BIND_AMOUNT = 1.00

# Версия текста согласия на автосписание — фиксируем в subscriptions при старте
# триала (доказательство акцепта при споре: ГК ст.438, ЗоЗПП ст.10).
TRIAL_CONSENT_VERSION = "trial-v1"

# Версия текста согласия на автосписание при ОБЫЧНОЙ оплате (галочка в окне
# оплаты на /pricing: «Согласен на автоматическое списание N ₽ раз в …»).
# Пишется в subscriptions.autopay_consent_version вместе с моментом и IP.
# Меняется текст галочки или договор о рекуррентах — поднимаем версию.
AUTOPAY_CONSENT_VERSION = "autopay-v1"
# Метка вместо версии: платёж с автопродлением создал фронт, который поле
# consent ещё не шлёт (старая сборка из кеша). Согласия сервер НЕ видел,
# autopay_consent_at остаётся NULL. Нужна, чтобы посчитать хвост старых
# клиентов перед включением строгого режима (BILLING_CONSENT_STRICT).
AUTOPAY_CONSENT_LEGACY = "legacy"


def trial_days(tier: str) -> int | None:
    """Длительность триала для tier ('basic'→14, 'pro'→7) или None если триала нет."""
    return TRIAL_DAYS.get(tier)


def _make_pair(tier: str, title_base: str, monthly_price: float, popular: bool = False) -> list[Plan]:
    """Создаёт пару monthly + yearly для одного tier'а. Годовая = 9.6×месячных (скидка 20%)."""
    # 20% скидка относительно (monthly × 12). Округление до 10 ₽ для эстетики.
    yearly_price_raw = monthly_price * 12 * 0.8
    yearly_price = round(yearly_price_raw / 10) * 10
    yearly_savings = round(monthly_price * 12 - yearly_price)
    return [
        Plan(
            plan_id=f"{tier}_monthly",
            tier=tier,
            period="monthly",
            title=f"{title_base} — месяц",
            description="Доступ на 30 дней",
            amount=monthly_price,
            duration_days=30,
            badge="Самый популярный" if popular else None,
        ),
        Plan(
            plan_id=f"{tier}_yearly",
            tier=tier,
            period="yearly",
            title=f"{title_base} — год",
            description=f"Доступ на 365 дней. Экономия {yearly_savings} ₽",
            amount=yearly_price,
            duration_days=365,
            badge="Скидка 20%",
        ),
    ]


# Все платные SKU (Premium убран 2026-05-20)
PLANS: dict[str, Plan] = {
    p.plan_id: p
    for p in [
        Plan(plan_id="channel_monthly", tier="channel", period="monthly",
             title="Канал — месяц", description="Закрытый Telegram-канал на 30 дней",
             amount=CHANNEL_MONTHLY, duration_days=30),
        Plan(plan_id="channel_yearly", tier="channel", period="yearly",
             title="Канал — год",
             description=f"Закрытый Telegram-канал на 365 дней. "
                         f"Экономия {round(CHANNEL_MONTHLY * 12 - CHANNEL_YEARLY)} ₽",
             amount=CHANNEL_YEARLY, duration_days=365,
             badge=f"Скидка {round((1 - CHANNEL_YEARLY / (CHANNEL_MONTHLY * 12)) * 100)}%"),
        *_make_pair("basic", "Basic", BASIC_MONTHLY),
        *_make_pair("pro", "Pro", PRO_MONTHLY, popular=True),
    ]
}


def get_plan(plan_id: str) -> Plan | None:
    """Вернёт Plan по id ('pro_monthly' и т.д.) или None."""
    return PLANS.get(plan_id)


def monthly_fallback(plan_id: str) -> Plan | None:
    """Для ГОДОВОГО плана вернуть МЕСЯЧНЫЙ того же tier (card-1 fallback при NSF).
    Для не-годовых планов, отсутствующих планов или tier'ов без месячной пары
    (напр. устаревший premium) → None (тогда fallback не делаем)."""
    p = PLANS.get(plan_id)
    if not p or p.period != "yearly":
        return None
    return PLANS.get(f"{p.tier}_monthly")


# === Retention-скидка (оффер в пути отмены подписки) ===
# Месячный план: 25% на 2 следующих продления. Годовой: «месяц в подарок»,
# из ближайшего годового продления вычитаем цену одного месяца того же тарифа
# (≈10% года). 25% от года стоили бы в 2,4 раза дороже.
# Годовая скидка хранится в рублях (subscriptions.discount_rub), pct у неё
# приблизительный: нужен триггеру billing_events и уведомлению админу.
RETENTION_PCT = 25
RETENTION_MONTHS = 2


def retention_terms(plan_id: str | None) -> dict | None:
    """Условия retention-скидки для плана или None (invite/триал без пары и т.п.).

    pct — % к каждому льготному списанию (в subscriptions.discount_pct),
    periods — сколько продлений подряд идут со скидкой,
    discount_rub — суммарная экономия; у годового это точная сумма вычета.
    full_rub / final_rub — цена периода (месяца или года) без скидки и со скидкой.
    """
    p = PLANS.get(plan_id or "")
    if not p:
        return None
    if p.period == "monthly":
        return {
            "period": "monthly",
            "pct": RETENTION_PCT,
            "periods": RETENTION_MONTHS,
            "discount_rub": round(p.amount * RETENTION_PCT / 100 * RETENTION_MONTHS),
            # цена одного месяца без скидки и со скидкой
            "full_rub": round(p.amount),
            "final_rub": round(p.amount * (100 - RETENTION_PCT) / 100),
        }
    if p.period == "yearly":
        monthly = monthly_fallback(plan_id or "")
        if not monthly:
            return None
        return {
            "period": "yearly",
            "pct": max(1, round(monthly.amount / p.amount * 100)),
            "periods": 1,
            "discount_rub": round(monthly.amount),
            # цена следующего года без скидки и со скидкой (для зачёркнутой цены)
            "full_rub": round(p.amount),
            "final_rub": round(p.amount - monthly.amount),
        }
    return None


def list_public_plans() -> list[Plan]:
    """Все планы для Pricing-страницы (в порядке tier → period)."""
    return list(PLANS.values())


def tiers_grouped() -> list[dict]:
    """
    Структура для UI: сгруппировано по tier'ам.
    Каждый tier отдаёт свои monthly и yearly варианты.
    Плюс фиктивный 'free' без цены — для показа на Pricing.
    """
    result = [
        {
            "tier": "free",
            "title": "Free",
            "description": "Базовый доступ к сайту",
            "monthly": None,
            "yearly": None,
            "is_current_default": True,
        }
    ]
    for tier in ("channel", "basic", "pro"):
        if tier == "channel" and not CHANNEL_ON_SALE:
            continue
        monthly = PLANS.get(f"{tier}_monthly")
        yearly = PLANS.get(f"{tier}_yearly")
        if not monthly:
            continue
        result.append({
            "tier": tier,
            "title": monthly.title.split(" — ")[0],  # "Pro"
            "description": f"Расширенный доступ на уровне {tier.title()}",
            "monthly": {
                "plan_id": monthly.plan_id,
                "amount": monthly.amount,
                "duration_days": monthly.duration_days,
                "badge": monthly.badge,
            },
            "yearly": {
                "plan_id": yearly.plan_id,
                "amount": yearly.amount,
                "duration_days": yearly.duration_days,
                "badge": yearly.badge,
            } if yearly else None,
        })
    return result
