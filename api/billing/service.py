"""
Бизнес-логика подписок — независимая от конкретного провайдера.

Основные операции:
  create_checkout_for_user  — создать платёж + subscription(pending) и вернуть URL
  activate_from_webhook     — после webhook.payment.succeeded → активировать подписку + поднять role
  cancel_by_webhook         — после payment.canceled / refund.succeeded → отменить
  sync_user_role            — посчитать tier по активным подпискам и записать в users.role
  expire_overdue            — для cron: найти и expire-нуть подписки с expires_at < now

Принципы:
  - Все мутации состояния проходят через этот файл (не через router напрямую).
  - Router только валидирует ввод и вызывает service.
  - Для idempotency — lookup по yk_payment_id (webhook могут прийти дважды).
"""
import logging
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from sqlalchemy import and_ as sa_and_
from sqlalchemy import or_ as sa_or_
from sqlalchemy import text as sa_text
from sqlalchemy.orm import Session

from api.billing import sale as sale_rules
from api.billing.factory import (
    get_payment_provider,
    get_provider_by_name,
    get_provider_for,
    get_provider_for_user,
)
from api.billing.plans import (
    AUTOPAY_CONSENT_LEGACY,
    AUTOPAY_CONSENT_VERSION,
    CHANNEL_ON_SALE,
    SITE_TIERS,
    TIER_LEVELS,
    get_plan,
    monthly_fallback,
)
from api.billing.provider import WebhookEvent
from api.models.payment_method import UserPaymentMethod
from api.models.subscription import Subscription
from api.models.user import User

log = logging.getLogger(__name__)


def is_test_user(user: User | None) -> bool:
    """Юзер в BILLING_TEST_USER_IDS — для прод-тестов платёжных сценариев."""
    if user is None:
        return False
    ids_raw = (os.getenv("BILLING_TEST_USER_IDS") or "").strip()
    if not ids_raw:
        return False
    return str(user.id) in {c.strip() for c in ids_raw.split(",") if c.strip()}


def test_price_for(user: User, default_amount: float) -> float:
    """
    Тестовая цена для прод-проверок рекуррента (например, привязки счёта по СБП).

    Применяется ТОЛЬКО юзерам из `BILLING_TEST_USER_IDS` (csv id'шников) и только
    к СУММЕ СПИСАНИЯ — витрина /plans и цены в UI остаются настоящими, реальный
    клиент купить Basic за 3₽ не может. Без env-переменных — полный no-op.

    Env: BILLING_TEST_USER_IDS=37, BILLING_TEST_PRICE_RUB=3
    Откат — убрать env + recreate api (без деплоя кода).
    """
    ids_raw = (os.getenv("BILLING_TEST_USER_IDS") or "").strip()
    price_raw = (os.getenv("BILLING_TEST_PRICE_RUB") or "").strip()
    if not ids_raw or not price_raw:
        return default_amount
    allowed = {chunk.strip() for chunk in ids_raw.split(",") if chunk.strip()}
    if str(user.id) not in allowed:
        return default_amount
    try:
        amount = float(price_raw)
    except ValueError:
        log.warning("BILLING_TEST_PRICE_RUB=%r не число — игнорирую", price_raw)
        return default_amount
    if amount <= 0:
        log.warning("BILLING_TEST_PRICE_RUB=%r <= 0 — игнорирую", price_raw)
        return default_amount
    log.warning(
        "BILLING TEST PRICE: user #%s платит %.2f₽ вместо %.2f₽ (тест-режим)",
        user.id, amount, default_amount,
    )
    return amount


def _upsert_payment_method(
    db: Session,
    user_id: int,
    event: WebhookEvent,
) -> UserPaymentMethod | None:
    """
    Создаёт или находит UserPaymentMethod на основе данных из webhook.

    Идемпотентно: если карта (user_id + rebill_id) уже есть (NOT deleted),
    обновляем last_used_at + возможно недостающие поля (last4, brand) и
    возвращаем существующую запись. Иначе создаём новую.

    Вызывается из activate_from_webhook когда event.rebill_id != None.
    """
    # Карта → match по rebill_id; СБП → по account_token (rebill_id у СБП пуст).
    is_sbp = bool(event.account_token) and not event.rebill_id
    if not event.rebill_id and not event.account_token:
        return None

    # Провайдер привязки — из события (при двух живых провайдерах webhook
    # ЮKassa не должен записать pm как tbank'овский); fallback — дефолт.
    provider_name = event.provider_name or get_payment_provider().name

    if is_sbp:
        existing = db.query(UserPaymentMethod).filter(
            UserPaymentMethod.user_id == user_id,
            UserPaymentMethod.account_token == event.account_token,
            UserPaymentMethod.deleted_at.is_(None),
        ).first()
    else:
        existing = db.query(UserPaymentMethod).filter(
            UserPaymentMethod.user_id == user_id,
            UserPaymentMethod.rebill_id == event.rebill_id,
            UserPaymentMethod.deleted_at.is_(None),
        ).first()

    now = datetime.now(timezone.utc)

    if existing:
        # Обновляем недостающие поля (если webhook принёс свежие данные)
        if event.card_last4 and not existing.card_last4:
            existing.card_last4 = event.card_last4
        if event.card_brand and not existing.card_brand:
            existing.card_brand = event.card_brand
        existing.last_used_at = now
        db.flush()
        log.info(
            "Payment method already exists: user=%s pm=%s (last_used updated)",
            user_id, existing.id,
        )
        return existing

    # Если у юзера ещё нет активных карт — новая будет default
    has_default = db.query(UserPaymentMethod).filter(
        UserPaymentMethod.user_id == user_id,
        UserPaymentMethod.deleted_at.is_(None),
        UserPaymentMethod.is_default.is_(True),
    ).first() is not None

    pm = UserPaymentMethod(
        user_id=user_id,
        provider=provider_name,
        method_type="sbp" if is_sbp else "card",
        rebill_id=event.rebill_id,
        account_token=event.account_token,
        bank_member_id=event.bank_member_id,
        customer_key=event.customer_key,
        card_last4=event.card_last4,
        card_brand=event.card_brand,
        is_default=not has_default,
        last_used_at=now,
    )
    db.add(pm)
    db.flush()
    log.info(
        "Created payment method: user=%s pm=%s type=%s brand=%s last4=%s default=%s",
        user_id, pm.id, pm.method_type, pm.card_brand, pm.card_last4, pm.is_default,
    )
    return pm


# ═══════════════════════════════════════════════════════════════════════════════
#  1. CHECKOUT — создание платёжной сессии для пользователя
# ═══════════════════════════════════════════════════════════════════════════════

def _demo_return_url(return_url: str) -> str:
    """
    Куда демо-терминал вернёт юзера после ввода карты: /billing/unavailable
    вместо /billing/success. И SuccessURL, и FailURL там одинаковы — исход у
    демо-платежа всегда один, «приём оплаты ещё не запущен».
    """
    for tail in ("/billing/success", "/billing/fail", "/billing/sbp"):
        if tail in return_url:
            return return_url.replace(tail, "/billing/unavailable")
    # Неизвестный шаблон — собираем из origin'а.
    parts = return_url.split("/")
    origin = "/".join(parts[:3]) if return_url.startswith("http") else ""
    return f"{origin}/billing/unavailable"


def assert_can_purchase(db: Session, user: User, plan, switch_down: bool = False) -> None:
    """
    switch_down=True — клиент на странице тарифов подтвердил переход на тариф
    ниже действующего («Перейти на Basic»): покупка разрешается, тариф выше
    дослуживает оплаченный срок, его автопродление выключится в момент оплаты
    (activate_from_webhook), а новая подписка начнётся после него.

    Гейты покупки, общие для всех способов оплаты: админ, подтверждённый
    email, запрет дубля/понижения тарифа. Кидает ValueError с текстом для UI.
    Вынесено из create_checkout_for_user, чтобы СБП-привязка
    (start_sbp_binding) проходила ровно те же проверки.
    """
    # Админу подписка не нужна — кроме тест-аккаунта (BILLING_TEST_USER_IDS):
    # он проходит настоящий путь оплаты по тест-цене (BILLING_TEST_PRICE_RUB),
    # чтобы проверить платёж на проде. Роль admin при этом не меняется
    # (sync_user_role её не трогает).
    if getattr(user, "role", None) == "admin" and not is_test_user(user):
        raise ValueError("У админа полный доступ — оформление подписок не требуется")

    if getattr(plan, "tier", None) == "channel" and not CHANNEL_ON_SALE:
        raise ValueError("Тариф пока недоступен")

    # === Гейт верификации email (ANTI-BYPASS, серверная проверка из БД) ===
    # Оплатить можно только с подтверждённым РЕАЛЬНЫМ email: иначе чек 54-ФЗ
    # уйдёт в никуда, и email юзеру не принадлежит. Фронт прячет кнопку оплаты
    # при !is_verified, но прямой вызов POST /api/billing/checkout с валидным JWT
    # закрывается здесь (is_verified читается живьём из user — в JWT его нет,
    # подделать нельзя). Покрывает: synthetic @oauth.local, неподтверждённый
    # добавленный email, неподтверждённую регистрацию по почте.
    user_email = (getattr(user, "email", "") or "")
    if (not user.is_verified) or user_email.endswith("@oauth.local"):
        raise ValueError("Подтвердите email перед оплатой")

    now = datetime.now(timezone.utc)
    sale = sale_rules.active_sale(now)
    offer = checkout_offer(db, user, plan, now)

    active_sub = current_subscription(db, user)
    # is_trial исключаем из дедуп-гейта: во время пробного периода юзер ДОЛЖЕН
    # иметь возможность оформить платную подписку досрочно (купленная active того
    # же tier через Guard 1 в renew_expiring_subs заглушит конвертацию триала).
    if active_sub and not active_sub.cancelled_at and not active_sub.is_trial:
        active_plan = get_plan(active_sub.plan_id)
        if active_plan:
            active_level = TIER_LEVELS.get(active_plan.tier, 0)
            card_level = TIER_LEVELS.get(plan.tier, 0)
            if card_level < active_level and not switch_down:
                raise ValueError(
                    f"У вас уже активен более высокий тариф ({active_plan.tier}). "
                    "Понижение тарифа возможно после окончания текущего периода."
                )
            if (card_level == active_level and active_sub.plan_id == plan.plan_id
                    and not offer["promo_code"]):
                # По акции тот же план купить можно: год прибавится к оплаченному.
                raise ValueError(
                    "Этот план уже активен. Сменить период — после окончания текущего."
                )

    if sale is not None and not sale.monthly_available and plan.period == "monthly":
        raise ValueError(
            f"Во время акции «{sale.title}» оформить можно только годовую подписку."
        )

    # Потолок оплаченного срока — для любых покупок, включая акционные.
    if sale_rules.exceeds_paid_ahead_cap(now, offer["expires_at"]):
        raise ValueError(
            f"Доступ уже оплачен до {offer['starts_at'].astimezone(sale_rules.MSK):%d.%m.%Y}. "
            "Оплатить подписку больше чем на 3 года вперёд нельзя."
        )


# ─────────────── Согласие на автосписание при обычной оплате ───────────────

def consent_strict() -> bool:
    """
    Строгий режим: платёж с автопродлением без поля consent отклоняется.

    По умолчанию выключен — переходный период: сборка фронта из кеша браузера
    поле consent ещё не шлёт (галочку она проверяла сама), и отказ сломал бы ей
    оплату. Включается env BILLING_CONSENT_STRICT=1 + recreate api, когда хвост
    старых клиентов иссяк (строки autopay_consent_version='legacy' перестали
    появляться). Явный consent=false отклоняется всегда, в обоих режимах.
    """
    return os.getenv("BILLING_CONSENT_STRICT", "").strip().lower() in ("1", "true", "yes")


def check_autopay_consent(consent: bool | None) -> bool:
    """
    Гейт согласия для платежа с автопродлением. True — согласие получено и его
    надо записать; False — старый фронт без поля (переходный период, пишем
    только метку 'legacy'). Нет согласия — ValueError с текстом для UI.
    """
    if consent is True:
        return True
    if consent is None and not consent_strict():
        return False
    raise ValueError("Требуется согласие на автоматическое списание")


def _save_autopay_consent(db: Session, sub: Subscription, given: bool, ip: str | None) -> None:
    """
    Пишет согласие на строку подписки: момент + версия текста + IP, либо метку
    'legacy' (старый фронт, согласия сервер не видел).

    Отдельный UPDATE в savepoint, а не поля ORM-объекта: если код выкатили
    раньше миграции 120 и колонок ещё нет, оплата не должна падать — теряем
    только запись согласия (и пишем об этом в лог).
    """
    try:
        with db.begin_nested():
            if given:
                db.execute(sa_text("""
                    UPDATE subscriptions
                    SET autopay_consent_at = :at, autopay_consent_version = :ver,
                        autopay_consent_ip = :ip
                    WHERE id = :id
                """), {
                    "at": datetime.now(timezone.utc), "ver": AUTOPAY_CONSENT_VERSION,
                    "ip": (ip or "")[:45] or None, "id": sub.id,
                })
            else:
                db.execute(sa_text(
                    "UPDATE subscriptions SET autopay_consent_version = :ver WHERE id = :id"
                ), {"ver": AUTOPAY_CONSENT_LEGACY, "id": sub.id})
    except Exception as e:
        log.error(
            "autopay consent: не записал для sub=%s (given=%s) — миграция 120 применена? %s",
            sub.id, given, e,
        )
        return
    if not given:
        log.warning(
            "autopay consent: sub=%s user=%s — фронт не прислал consent (старая сборка), "
            "пропускаю по переходному периоду", sub.id, sub.user_id,
        )


def _copy_autopay_consent(db: Session, src_id: int, dst_id: int | None) -> None:
    """Перенос согласия с заявки на привязку СБП на подписку, созданную списанием."""
    if not dst_id or dst_id == src_id:
        return
    try:
        with db.begin_nested():
            db.execute(sa_text("""
                UPDATE subscriptions
                SET autopay_consent_at = (SELECT autopay_consent_at FROM subscriptions WHERE id = :src),
                    autopay_consent_version = (SELECT autopay_consent_version FROM subscriptions WHERE id = :src),
                    autopay_consent_ip = (SELECT autopay_consent_ip FROM subscriptions WHERE id = :src)
                WHERE id = :dst
            """), {"src": src_id, "dst": dst_id})
        db.commit()
    except Exception as e:
        log.error("autopay consent: не перенёс с sub=%s на sub=%s: %s", src_id, dst_id, e)



def create_checkout_for_user(
    db: Session,
    user: User,
    plan_id: str,
    return_url: str,
    widget_mode: bool = False,
    recurrent: bool = False,
    rail: str = "card",
    source: dict | None = None,
    consent: bool | None = None,
    consent_ip: str | None = None,
    switch_down: bool = False,
) -> dict:
    """
    Создаёт subscription(pending) + платёж у провайдера.

    consent — согласие на автосписание из окна оплаты. Обязательно, когда платёж
    с автопродлением (recurrent=True или СБП); None — старый фронт без поля,
    см. check_autopay_consent. Момент, версия текста и consent_ip пишутся на
    строку подписки.

    rail='card' (по умолчанию) → возвращает confirmation_url (redirect на оплату).
    rail='sbp' → СБП по QR: возвращает qr_image (картинка) + qr_payload (ссылка),
    confirmation_url пуст; фронт ведёт на /billing/sbp.

    Возвращает {subscription_id, payment_id, confirmation_url, qr_image,
    qr_payload, rail, plan_id, tier, amount}.
    """
    plan = get_plan(plan_id)
    if not plan:
        raise ValueError(f"Unknown plan_id: {plan_id}")

    # Защита от дубликата: нельзя купить тот же или более низкий tier,
    # если у user'а уже active подписка (без cancelled_at).
    #
    # Правила (зеркало UI-логики на PricingPage):
    #   - admin → блокируем все покупки (у него full access)
    #   - active sub без cancelled_at:
    #       cardLevel < activeLevel → блок (downgrade недоступен)
    #       cardLevel == activeLevel && plan_id == active → блок (тот же план)
    #       иначе → разрешаем (period switch / upgrade)
    #   - active sub с cancelled_at (юзер отменил, доступ до expires) →
    #       разрешаем продление того же плана и всё что выше
    assert_can_purchase(db, user, plan, switch_down=switch_down)

    # Роутинг: новые юзеры (env BILLING_DEMO_SINCE) — на демо-терминал T-Bank,
    # тест-юзеры ЮKassa (env YOOKASSA_TEST_USER_IDS) — в ЮKassa, остальные —
    # через дефолт (T-Bank). Без env — прежнее поведение.
    provider = get_provider_for(user)

    # Демо-терминал: форма оплаты настоящая, но подписки по ней не будет
    # (см. _verify_with_provider / activate_from_webhook). Карту не привязываем
    # — RebillId демо-терминала на боевом всё равно нерабочий, а юзер вернётся
    # на /billing/unavailable с текстом «оплата временно недоступна».
    if provider.name == "tbank_demo":
        # СБП на демо-терминале смысла не имеет: фронт увёл бы юзера на
        # /billing/sbp ждать подтверждения, которого не будет. Честный отказ.
        if rail == "sbp":
            raise ValueError("Оплата через СБП временно недоступна")
        recurrent = False
        return_url = _demo_return_url(return_url)

    # Согласие на автосписание — только там, где оно будет: карта с
    # Recurrent="Y" и СБП (всегда с привязкой счёта). Проверяем ДО создания
    # строки подписки и платежа у банка.
    autopay = recurrent or rail == "sbp"
    consent_given = check_autopay_consent(consent) if autopay else False

    # Тестовая цена ЮKassa: ТОЛЬКО для тест-юзеров этого провайдера — НЕ
    # глобальный override (реальный юзер не должен купить Basic за 5₽).
    offer = checkout_offer(db, user, plan)
    checkout_amount = test_price_for(user, offer["amount"])
    if provider.name == "yookassa":
        test_price = os.getenv("YOOKASSA_TEST_PRICE_RUB", "").strip()
        if test_price:
            try:
                checkout_amount = float(test_price)
            except ValueError:
                log.warning("YOOKASSA_TEST_PRICE_RUB=%r не число — игнорирую", test_price)

    # 1. Создаём запись subscription со статусом 'pending'
    sub = Subscription(
        user_id=user.id,
        tier=plan.tier,
        period=plan.period,
        plan_id=plan.plan_id,
        amount=checkout_amount,
        currency="RUB",
        status="pending",
        **(source or {}),
    )
    db.add(sub)
    db.flush()  # нужен sub.id до commit'а
    if autopay:
        _save_autopay_consent(db, sub, consent_given, consent_ip)
    _set_sale_fields(db, sub, promo_code=offer["promo_code"])

    # 2. Зовём провайдера. user.email/phone используется провайдером
    # для построения Receipt (54-ФЗ).
    customer_email = getattr(user, "email", None) or None
    customer_phone = getattr(user, "phone", None) or None
    metadata = {
        "user_id": str(user.id),
        "subscription_id": str(sub.id),
        "plan_id": plan.plan_id,
    }
    try:
        if rail == "sbp":
            # СБП всегда recurrent (привязка счёта во время первой оплаты).
            # customer_key обязателен; sub помечаем как оплаченную через СБП.
            sub.yk_method = "sbp"
            session = provider.create_sbp_checkout(  # type: ignore[attr-defined]
                amount=checkout_amount,
                currency="RUB",
                description=f"{plan.title} — user #{user.id}",
                metadata=metadata,
                customer_email=customer_email,
                customer_phone=customer_phone,
                recurrent=True,
                customer_key=str(user.id),
            )
        else:
            session = provider.create_checkout(
                amount=checkout_amount,
                currency="RUB",
                description=f"{plan.title} — user #{user.id}",
                return_url=return_url,
                metadata=metadata,
                customer_email=customer_email,
                customer_phone=customer_phone,
                widget_mode=widget_mode,
                recurrent=recurrent,
                # CustomerKey — обязательный когда recurrent=True. Уникальный
                # идентификатор клиента у эквайера; у нас str(user.id).
                customer_key=str(user.id) if recurrent else None,
            )
    except Exception as e:
        # Платёж не создался — помечаем fail и пробрасываем
        sub.status = "failed"
        db.commit()
        log.error("create_checkout_for_user: provider failed (rail=%s): %s", rail, e)
        raise

    # 3. Сохраняем payment_id от провайдера в нашу подписку
    sub.yk_payment_id = session.payment_id
    # СБП: RequestKey привязки — reconciler по нему дотянет AccountToken+BankMemberId
    # после оплаты (resolve_sbp_bindings в orchestrator).
    if rail == "sbp":
        sub.sbp_request_key = getattr(session, "request_key", None)
    db.commit()

    log.info(
        "Created subscription #%s (pending) for user #%s: plan=%s amount=%.2f "
        "provider=%s payment_id=%s",
        sub.id, user.id, plan.plan_id, checkout_amount, provider.name,
        session.payment_id,
    )

    return {
        "subscription_id": sub.id,
        "payment_id": session.payment_id,
        "confirmation_url": session.confirmation_url,
        "qr_image": getattr(session, "qr_image", None),
        "qr_payload": getattr(session, "qr_payload", None),
        "rail": rail,
        "plan_id": plan.plan_id,
        "tier": plan.tier,
        "amount": checkout_amount,
    }


# ═══════════════════════════════════════════════════════════════════════════════
#  2. WEBHOOK — активация / отмена
# ═══════════════════════════════════════════════════════════════════════════════

def _verify_with_provider(sub: Subscription, provider_name: str | None = None) -> bool:
    """
    Дополнительная проверка: GET состояния платежа у провайдера, чтобы
    убедиться что он реально CONFIRMED. Защита от подделки webhook'ов
    (T-Bank: даже если угадали Token; ЮKassa вообще не подписывает
    уведомления — эта проверка там единственная линия обороны).

    provider_name — от события (event.provider_name): при двух живых
    провайдерах платёж ЮKassa нельзя проверять T-Bank'ом GetState.
    """
    provider = get_provider_by_name(provider_name) if provider_name else get_payment_provider()
    if provider.name == "tbank_demo":
        # Демо-терминал: витрина оплаты без реального приёма денег. Даже
        # CONFIRMED там не должен активировать подписку — жёсткий отказ.
        log.info(
            "verify: sub=%s оплачена на демо-терминале — подписка не активируется",
            sub.id,
        )
        return False
    if provider.name == "stub":
        return True  # stub доверяем всегда
    if provider.name not in ("tbank", "yookassa"):
        return True  # другие провайдеры — настраивать отдельно
    # tbank и yookassa возвращают единую форму {"Status": ...} (yookassa
    # нормализует свои статусы к T-Bank-подобным — см. yookassa.verify_payment)
    info = provider.verify_payment(sub.yk_payment_id)  # type: ignore[attr-defined]
    if info is None:
        log.warning(
            "verify failed: payment %s not found in %s",
            sub.yk_payment_id, provider.name,
        )
        return False
    return info.get("Status", "").upper() == "CONFIRMED"


def renewal_period_start(now: datetime, prev_expires: list[datetime | None]) -> datetime:
    """
    С какого момента считать срок новой подписки: с конца самого позднего ещё
    не истёкшего периода того же tier, иначе с `now`. Не раньше `now` — если
    старый период уже кончился (оплата прошла со 2-3 попытки), дыру не
    компенсируем задним числом.
    """
    start = now
    for exp in prev_expires:
        if exp is not None and _aware(exp) > start:
            start = _aware(exp)
    return start


def _paid_until(db: Session, sub: Subscription, now: datetime) -> datetime:
    """Конец уже оплаченного доступа того же tier (без триалов) или now."""
    return _paid_until_for(db, sub.user_id, sub.tier, now, exclude_id=sub.id)


def _paid_until_for(db: Session, user_id: int, tier: str, now: datetime,
                    exclude_id: int | None = None) -> datetime:
    # Тарифы НЕ НИЖЕ покупаемого: новый срок продолжает уже оплаченный, а не
    # идёт параллельно ему. Тот же тариф — обычное сложение сроков; старший
    # (Basic куплен при действующем отменённом Pro) — Basic начнётся после Pro,
    # иначе клиент оплатил бы дни, которыми не может воспользоваться.
    q = db.query(Subscription.expires_at).filter(
        Subscription.user_id == user_id,
        Subscription.tier.in_(sale_rules.same_or_higher_tiers(tier) or [tier]),
        Subscription.status == "active",
        Subscription.is_trial.is_(False),
        Subscription.expires_at > now,
    )
    if exclude_id is not None:
        q = q.filter(Subscription.id != exclude_id)
    return renewal_period_start(now, [r[0] for r in q.all()])


def _convertible_lower_subs(db: Session, user_id: int, tier: str, now: datetime,
                            exclude_id: int | None = None) -> list[Subscription]:
    """Оплаченные действующие подписки младших тарифов, остаток которых
    пересчитывается в дни `tier`. Триалы и инвайты не в счёт — за них не платили."""
    q = db.query(Subscription).filter(
        Subscription.user_id == user_id,
        Subscription.status == "active",
        Subscription.is_trial.is_(False),
        Subscription.yk_payment_id.isnot(None),
        Subscription.amount > 0,
        Subscription.expires_at > now,
    )
    if exclude_id is not None:
        q = q.filter(Subscription.id != exclude_id)
    return [s for s in q.all() if sale_rules.upgrade_ratio(s.tier, tier)]


def _promo_used(db: Session, user_id: int, code: str) -> bool:
    """Покупал ли аккаунт уже по этой акции (оплаченная и не возвращённая покупка).

    Ошибка запроса (миграция 123 не применена) = «использовано»: без колонки
    лимит «один раз на аккаунт» не проверить, значит по акции не продаём.
    """
    try:
        with db.begin_nested():
            row = db.execute(sa_text("""
                SELECT 1 FROM subscriptions
                WHERE user_id = :uid AND promo_code = :code
                  AND started_at IS NOT NULL AND status <> 'refunded'
                LIMIT 1
            """), {"uid": user_id, "code": code}).first()
        return row is not None
    except Exception as e:
        log.error("sale: не смог проверить лимит акции user=%s: %s", user_id, e)
        return True


def _promo_code_of(db: Session, sub: Subscription) -> str | None:
    """Метка акции подписки (колонка вне ORM); None и при ошибке запроса."""
    try:
        with db.begin_nested():
            return db.execute(
                sa_text("SELECT promo_code FROM subscriptions WHERE id = :id"), {"id": sub.id}
            ).scalar()
    except Exception as e:
        log.error("sale: не прочитал promo_code sub=%s: %s", sub.id, e)
        return None


def _other_promo_purchase(db: Session, sub: Subscription, code: str) -> int | None:
    """id другой оплаченной подписки этого клиента по той же акции (лимит — одна)."""
    try:
        with db.begin_nested():
            return db.execute(sa_text("""
                SELECT id FROM subscriptions
                WHERE user_id = :uid AND promo_code = :code AND id <> :id
                  AND started_at IS NOT NULL AND status <> 'refunded'
                ORDER BY id LIMIT 1
            """), {"uid": sub.user_id, "code": code, "id": sub.id}).scalar()
    except Exception:
        return None


def _log_billing_event(db: Session, kind: str, sub: Subscription) -> None:
    """Событие для FRAME · Касса; в savepoint, чтобы сбой журнала не откатил оплату."""
    try:
        with db.begin_nested():
            new_id = db.execute(sa_text("""
                INSERT INTO billing_events
                    (kind, user_id, subscription_id, payment_method_id, new_status, amount)
                VALUES (:kind, :uid, :sid, :pm, :st, :amount)
                RETURNING id
            """), {
                "kind": kind, "uid": sub.user_id, "sid": sub.id,
                "pm": sub.payment_method_id, "st": sub.status, "amount": sub.amount,
            }).scalar()
            db.execute(sa_text("SELECT pg_notify('billing_event', :id)"), {"id": str(new_id)})
    except Exception as e:
        log.error("billing event %s: не записал для sub=%s: %s", kind, sub.id, e)


def _restore_converted(db: Session, sub: Subscription, now: datetime) -> int:
    """
    Деньги за `sub` вернули, а при её покупке остаток младшего тарифа был
    переведён в её дни и младшая подписка закрыта. Возвращаем младшую к её
    прежнему сроку — иначе клиент потерял бы оплаченный Basic вместе с
    возвращённым Pro. Автопродление у неё остаётся выключенным.
    """
    try:
        with db.begin_nested():
            rows = db.execute(sa_text("""
                SELECT id, converted_expires_at FROM subscriptions
                WHERE converted_into = :id AND converted_expires_at IS NOT NULL
            """), {"id": sub.id}).all()
    except Exception as e:
        log.error("sale: не нашёл переведённые подписки для sub=%s: %s", sub.id, e)
        return 0
    restored = 0
    for old_id, old_expires in rows:
        old = db.query(Subscription).filter(Subscription.id == old_id).first()
        if old is None or old.status != "expired":
            continue
        if isinstance(old_expires, str):
            old_expires = datetime.fromisoformat(old_expires)
        if _aware(old_expires) <= now:
            continue  # она бы уже закончилась сама
        old.expires_at = old_expires
        old.status = "active"
        db.flush()
        _set_sale_fields(db, old, clear_conversion=True)
        restored += 1
        log.info("refund sub=%s: подписка #%s (%s) восстановлена до %s",
                 sub.id, old.id, old.tier, old_expires)
    return restored


def _set_sale_fields(db: Session, sub: Subscription, promo_code: str | None = None,
                     bonus_days: int | None = None, gift_days: int | None = None,
                     converted_into: int | None = None,
                     converted_expires_at: datetime | None = None,
                     clear_conversion: bool = False) -> None:
    """Колонки акции/пересчёта — прямым UPDATE в savepoint (они вне ORM)."""
    sets, params = [], {"id": sub.id}
    if promo_code:
        sets.append("promo_code = :promo")
        params["promo"] = promo_code
    if bonus_days:
        sets.append("bonus_days = :bonus")
        params["bonus"] = bonus_days
    if gift_days:
        sets.append("gift_days = :gift")
        params["gift"] = gift_days
    if converted_into:
        sets.append("converted_into = :into")
        sets.append("converted_expires_at = :cexp")
        params["into"] = converted_into
        params["cexp"] = converted_expires_at
    if clear_conversion:
        sets.append("converted_into = NULL")
        sets.append("converted_expires_at = NULL")
    if not sets:
        return
    try:
        with db.begin_nested():
            db.execute(sa_text(f"UPDATE subscriptions SET {', '.join(sets)} WHERE id = :id"), params)
    except Exception as e:
        log.error("sale: не записал %s для sub=%s: %s", list(params), sub.id, e)


def checkout_offer(db: Session, user: User, plan, now: datetime | None = None) -> dict:
    """
    Что клиент получит, купив `plan` прямо сейчас: цена (с акцией или без),
    с какого дня и до какого действует, сколько дней добавится за остаток
    младшего тарифа. Одна функция для гейта покупки, создания платежа и
    предпросмотра в окне оплаты — чтобы обещанное совпадало со списанным.
    """
    now = now or datetime.now(timezone.utc)
    sale = sale_rules.active_sale(now)
    amount, promo_code = float(plan.amount), None
    gift = 0
    if (sale is not None and sale_rules.is_sale_plan(plan, sale)
            and not _promo_used(db, user.id, sale.code)):
        amount, promo_code = sale_rules.sale_price(plan, sale), sale.code
        gift = sale.gift_days(plan.tier)

    starts_at = _paid_until_for(db, user.id, plan.tier, now)
    bonus, bonus_from = 0, None
    lower = _convertible_lower_subs(db, user.id, plan.tier, now)
    for from_tier in {c.tier for c in lower}:
        left = max(_aware(c.expires_at) for c in lower if c.tier == from_tier) - now
        bonus += sale_rules.bonus_days(from_tier, plan.tier, left)
        bonus_from = from_tier
    return {
        "amount": amount,
        "full_amount": float(plan.amount),
        "promo_code": promo_code,
        "starts_at": starts_at,
        "expires_at": starts_at + timedelta(days=plan.duration_days + bonus + gift),
        "bonus_days": bonus,
        "gift_days": gift,
        "bonus_from": bonus_from if bonus else None,
    }


# Сколько после активации принимаем привязку карты из опоздавшего webhook'а.
LATE_BINDING_HOURS = 24


def find_double_charge(db: Session, sub: Subscription) -> Subscription | None:
    """
    Другая оплаченная подписка того же tier, которая активировалась, ПОКА `sub`
    ждала оплаты (между её созданием и активацией). Обе оплачены за один и тот
    же период — это двойное списание.

    Обычное продление сюда не попадает: его строка создаётся и активируется в
    один момент, втиснуться между нечему.
    """
    if sub.is_trial or not sub.yk_payment_id or sub.started_at is None or sub.created_at is None:
        return None
    return db.query(Subscription).filter(
        Subscription.user_id == sub.user_id,
        Subscription.id != sub.id,
        Subscription.tier == sub.tier,
        Subscription.is_trial.is_(False),
        Subscription.yk_payment_id.isnot(None),
        Subscription.amount > 0,
        Subscription.status == "active",
        Subscription.started_at > sub.created_at,
        Subscription.started_at <= sub.started_at,
    ).order_by(Subscription.started_at.desc()).first()


def _log_double_charge(db: Session, sub: Subscription) -> None:
    """Событие для FRAME · Касса (admin_notify, kind='double_charge').

    В savepoint: сбой журнала не должен откатить активацию оплаченной подписки.
    """
    try:
        with db.begin_nested():
            new_id = db.execute(sa_text("""
                INSERT INTO billing_events
                    (kind, user_id, subscription_id, payment_method_id, new_status, amount)
                VALUES ('double_charge', :uid, :sid, :pm, 'active', :amount)
                RETURNING id
            """), {
                "uid": sub.user_id, "sid": sub.id,
                "pm": sub.payment_method_id, "amount": sub.amount,
            }).scalar()
            db.execute(sa_text("SELECT pg_notify('billing_event', :id)"), {"id": str(new_id)})
    except Exception as e:
        log.error("double_charge: не записал событие для sub=%s: %s", sub.id, e)


def activate_from_webhook(db: Session, event: WebhookEvent) -> Subscription | None:
    """
    Активирует подписку после webhook.payment.succeeded.
    Идемпотентна — повторный вызов с тем же event ничего не сломает.
    """
    # Демо-терминал: сюда события попадать не должны (его webhook у T-Bank не
    # зарегистрирован, а чужой Token не проходит проверку подписи), но гасим
    # явно — активации по демо-платежу не бывает никогда.
    if event.provider_name == "tbank_demo":
        log.info(
            "activate_from_webhook: demo-платёж %s игнорируется", event.payment_id
        )
        return None

    sub = db.query(Subscription).filter(
        Subscription.yk_payment_id == event.payment_id
    ).first()
    if not sub:
        log.warning("activate_from_webhook: no subscription for payment_id=%s", event.payment_id)
        return None

    if sub.status == "active":
        # Подписку уже включил /sync со страницы «Оплата прошла» (GetState), а
        # он привязку карты не приносит — RebillId/AccountToken есть только в
        # webhook'е. Раньше опоздавший webhook здесь просто выходил, и клиент
        # оставался с оплаченной подпиской без автопродления (sub 342, 20.11.2026:
        # у банка карта с RebillId есть, у нас нет). Досохраняем привязку.
        # Подпись webhook'а уже проверена в parse_webhook. Окно сутки — чтобы
        # повтор старого уведомления не вернул карту, которую клиент отвязал.
        if (
            sub.payment_method_id is None
            and not sub.is_trial
            and (event.rebill_id or event.account_token)
            and sub.started_at is not None
            and _aware(sub.started_at) > datetime.now(timezone.utc) - timedelta(hours=LATE_BINDING_HOURS)
        ):
            pm = _upsert_payment_method(db, sub.user_id, event)
            if pm:
                sub.payment_method_id = pm.id
                if event.payment_method:
                    sub.yk_method = event.payment_method
                db.commit()
                log.info(
                    "activate_from_webhook: sub=%s уже активна — досохранил привязку pm=%s "
                    "из опоздавшего webhook'а", sub.id, pm.id,
                )
                return sub
        log.info("activate_from_webhook: already active (idempotent) sub=%s", sub.id)
        return sub  # идемпотентно

    # Guard 2 (анти-double-charge для card-1): НЕ реанимировать поздним
    # webhook'ом failed-попытку, если юзер уже перешёл на более новую активную
    # подписку того же tier (напр. годовой провалился по NSF → списан месячный
    # того же уровня). Активировать обе = двойное списание. При таймауте без
    # fallback (нет более новой active того же tier) реанимация остаётся
    # корректной — гард срабатывает ТОЛЬКО при наличии superseding-подписки.
    if sub.status == "failed":
        superseded_by = db.query(Subscription).filter(
            Subscription.user_id == sub.user_id,
            Subscription.tier == sub.tier,
            Subscription.id != sub.id,
            Subscription.status == "active",
            Subscription.created_at > sub.created_at,
        ).first()
        if superseded_by:
            log.warning(
                "activate_from_webhook: skip late reactivation of failed sub=%s "
                "— superseded by newer active sub=%s (same tier=%s)",
                sub.id, superseded_by.id, sub.tier,
            )
            return None

    # Double-check с провайдером (роутим по источнику события)
    if not _verify_with_provider(sub, event.provider_name):
        log.warning("activate_from_webhook: verification failed for sub=%s", sub.id)
        return None

    # Сверка суммы: webhook должен принести ровно ту сумму, что мы выставили в
    # подписке (sub.amount уже учитывает retention-скидку). Подпись Token и так
    # покрывает Amount, так что это defense-in-depth — ловит рассинхрон сумм /
    # манипуляцию на стороне эквайера, не даёт активировать подписку, оплаченную
    # на другую сумму. Допуск 1 коп. на float-погрешность.
    if event.amount is not None and sub.amount is not None:
        if abs(float(event.amount) - float(sub.amount)) > 0.01:
            log.warning(
                "activate_from_webhook: amount mismatch sub=%s — ожидали %.2f, "
                "webhook принёс %.2f. НЕ активирую.",
                sub.id, float(sub.amount), float(event.amount),
            )
            return None

    # Активируем
    plan = get_plan(sub.plan_id)
    now = datetime.now(timezone.utc)
    # Автосписание (charge_recurrent) создаёт строку уже с payment_method_id;
    # у оплаты на форме он появляется только ниже, из webhook'а.
    is_user_purchase = sub.payment_method_id is None
    sub.status = "active"
    # started_at = момент оплаты (по нему считает выручку /admin/stats).
    # Срок считаем от конца уже оплаченного периода того же tier: продление
    # списывает за сутки до конца, и раньше новый период начинался с момента
    # списания — клиент терял ~23ч каждый месяц.
    sub.started_at = now
    period_start = _paid_until(db, sub, now)
    sub.expires_at = period_start + timedelta(days=plan.duration_days) if plan else None

    # Повышение тарифа: неиспользованный остаток младшего тарифа переводим в
    # дополнительные дни нового (sale.UPGRADE_DAYS_PER_DAY, 2 дня Basic = 1 день
    # Pro) и закрываем младший — иначе один и тот же оплаченный срок сработал
    # бы дважды.
    converted = _convertible_lower_subs(db, sub.user_id, sub.tier, now, exclude_id=sub.id)
    if converted and sub.expires_at is not None:
        bonus = 0
        for from_tier in {c.tier for c in converted}:
            left = max(_aware(c.expires_at) for c in converted if c.tier == from_tier) - now
            bonus += sale_rules.bonus_days(from_tier, sub.tier, left)
        if bonus > 0:
            sub.expires_at = sub.expires_at + timedelta(days=bonus)
            for c in converted:
                log.info(
                    "activate_from_webhook: остаток подписки #%s (%s до %s) переведён в дни %s",
                    c.id, c.tier, c.expires_at, sub.tier,
                )
                _set_sale_fields(db, c, converted_into=sub.id, converted_expires_at=c.expires_at)
                c.expires_at = now
                c.status = "expired"
                if c.cancelled_at is None:
                    c.cancelled_at = now
            db.flush()
            _set_sale_fields(db, sub, bonus_days=bonus)

    # Покупка по акции: подарочные дни сверх оплаченного срока.
    promo_code = _promo_code_of(db, sub)
    promo_sale = sale_rules.sale_by_code(promo_code)
    if promo_sale is not None and sub.expires_at is not None:
        gift = promo_sale.gift_days(sub.tier)
        if gift > 0:
            sub.expires_at = sub.expires_at + timedelta(days=gift)
            db.flush()
            _set_sale_fields(db, sub, gift_days=gift)
    sub.yk_method = event.payment_method

    # Если webhook принёс RebillId (карта) ИЛИ AccountToken (СБП) — это был
    # recurrent-платёж: сохраняем привязку в user_payment_methods и линкуем к sub.
    if event.rebill_id or event.account_token:
        pm = _upsert_payment_method(db, sub.user_id, event)
        if pm:
            sub.payment_method_id = pm.id

    db.flush()

    # Апгрейд гасит авто-продление старых подписок НИЖЕ нового tier'а: иначе
    # старая basic с payment_method_id остаётся active+не-cancelled, а дедуп в
    # renew_expiring_subs матчит только ТОТ ЖЕ tier → крон продолжил бы
    # списывать basic параллельно с pro (двойная оплата). Оплаченный период
    # они дослуживают (expires_at не трогаем) — выключается только продление.
    new_level = TIER_LEVELS.get(sub.tier, 0)
    lower_subs = db.query(Subscription).filter(
        Subscription.user_id == sub.user_id,
        Subscription.id != sub.id,
        Subscription.status == "active",
        Subscription.cancelled_at.is_(None),
    ).all()
    for old_sub in lower_subs:
        # Гасим авто-продление: (а) подписок строго НИЖЕ нового tier (апгрейд),
        # (б) ЛЮБОГО активного ТРИАЛА — покупка/конверсия закрывает пробный период,
        # чтобы он не списался повторно (ревью #1/#3). is_trial есть только у
        # триал-строк → реальные платные подписки тем же/выше tier не затрагиваются.
        # (в) подписки ТОГО ЖЕ tier, если новую клиент оплатил сам на форме:
        # автопродление должно остаться одно — у только что купленной. Сроки
        # при этом складываются (_paid_until). Продления крона сюда не попадают
        # (is_user_purchase=False): продлеваемую строку закрывает Guard 1.
        same_tier_repurchase = is_user_purchase and old_sub.tier == sub.tier
        # (г) подписки ВЫШЕ нового tier: клиент перешёл на тариф ниже (кнопка
        # «Перейти на Basic»). Старший тариф дослуживает оплаченный срок, новая
        # подписка начнётся после него (_paid_until), а продлеваться дальше
        # должна только она. Без флага от формы: другого пути оплатить младший
        # тариф при действующем неотменённом старшем нет (assert_can_purchase),
        # а условие по факту оплаты не теряется на асинхронном СБП-списании.
        switched_down = TIER_LEVELS.get(old_sub.tier, 0) > new_level and not sub.is_trial
        if (old_sub.is_trial or TIER_LEVELS.get(old_sub.tier, 0) < new_level
                or same_tier_repurchase or switched_down):
            old_sub.cancelled_at = now
            log.info(
                "activate_from_webhook: %s — отключено авто-продление подписки #%s "
                "(tier=%s, is_trial=%s, дослужит до %s)",
                "конверсия/покупка поверх триала" if old_sub.is_trial
                else "покупка поверх того же тарифа" if same_tier_repurchase
                else f"переход на тариф ниже ({sub.tier})" if switched_down
                else f"upgrade to {sub.tier}",
                old_sub.id, old_sub.tier, old_sub.is_trial, old_sub.expires_at,
            )

    # Двойное списание: пока эта оплата ждала подтверждения, за тот же тариф
    # прошла ещё одна (крон продлил, пока форма была открыта, или клиент оплатил
    # две формы). Сроки уже сложились, деньги сами не возвращаем — зовём админа.
    twin = find_double_charge(db, sub)
    if twin is not None:
        log.warning(
            "activate_from_webhook: ДВОЙНОЕ СПИСАНИЕ user=%s tier=%s: sub=%s и sub=%s",
            sub.user_id, sub.tier, twin.id, sub.id,
        )
        _log_double_charge(db, sub)

    # Вторая покупка по одной акции (лимит — одна на аккаунт): клиент открыл две
    # формы до оплаты первой. Деньги приняты, срок выдан — решает админ.
    if promo_code and _other_promo_purchase(db, sub, promo_code) is not None:
        log.warning("activate_from_webhook: вторая покупка по акции %s user=%s sub=%s",
                    promo_code, sub.user_id, sub.id)
        _log_billing_event(db, "promo_twice", sub)

    # Поднимаем роль user'а если нужно
    user = db.query(User).filter(User.id == sub.user_id).first()
    if user:
        sync_user_role(db, user)

    db.commit()
    log.info(
        "Activated subscription #%s for user #%s: tier=%s expires=%s method=%s pm=%s",
        sub.id, sub.user_id, sub.tier, sub.expires_at,
        event.payment_method, sub.payment_method_id,
    )
    return sub


def cancel_by_webhook(db: Session, event: WebhookEvent) -> Subscription | None:
    """Обработка webhook.payment.canceled / refund.succeeded."""
    sub = db.query(Subscription).filter(
        Subscription.yk_payment_id == event.payment_id
    ).first()
    if not sub:
        return None

    # Триал: возврат 1₽-привязки — ОЖИДАЕМЫЙ (инициируем сами после активации) и
    # НЕ должен гасить активный триал. У активного триала yk_payment_id обнулён в
    # complete_trial_binding, поэтому сюда он обычно не попадёт; гард — на случай гонки.
    if getattr(sub, "is_trial", False) and sub.status == "active":
        log.info("cancel_by_webhook: пропускаем активный триал sub=%s (event=%s)", sub.id, event.event_type)
        return sub

    now = datetime.now(timezone.utc)
    if event.event_type == "refund.succeeded":
        sub.status = "refunded"
        db.flush()
        _restore_converted(db, sub, now)
    else:
        # failed остаётся failed: charge_recurrent уже пометил отказ, а вебхук
        # CANCELED/REJECTED приходит следом. Раньше он превращал отказ в
        # cancelled, и такие строки выглядели как оплаченные.
        sub.status = "failed" if sub.status in ("pending", "failed") else "cancelled"
    sub.cancelled_at = now

    db.flush()

    user = db.query(User).filter(User.id == sub.user_id).first()
    if user:
        sync_user_role(db, user)

    db.commit()
    log.info("Cancelled subscription #%s (event=%s)", sub.id, event.event_type)
    return sub


# ═══════════════════════════════════════════════════════════════════════════════
#  3. Sync user.role — пересчёт роли по активным подпискам
# ═══════════════════════════════════════════════════════════════════════════════

def sync_user_role(db: Session, user: User) -> str:
    """
    Пересчитывает users.role по активным подпискам:
      — если есть active subscription с expires_at > now → берём max tier среди активных
      — если нет → role = 'free' (было 'user' — мигрируем на 'free')
    admin НЕ трогаем (это ручная роль, не от подписки).
    """
    if user.role == "admin":
        return "admin"

    now = datetime.now(timezone.utc)
    active_subs = db.query(Subscription).filter(
        Subscription.user_id == user.id,
        Subscription.status == "active",
        Subscription.expires_at > now,
    ).all()

    if not active_subs:
        new_role = "free"
    else:
        # Берём наивысший tier среди активных
        best_tier = max(active_subs, key=lambda s: TIER_LEVELS.get(s.tier, 0)).tier
        # channel даёт только закрытый Telegram-канал: на сайте это Free.
        new_role = best_tier if best_tier in SITE_TIERS else "free"

    if user.role != new_role:
        log.info("sync_user_role: user #%s %s → %s", user.id, user.role, new_role)
        user.role = new_role
        db.flush()

    return new_role


# ═══════════════════════════════════════════════════════════════════════════════
#  4. Cron — expire просроченные подписки
# ═══════════════════════════════════════════════════════════════════════════════

def expire_overdue(db: Session) -> int:
    """
    Ищет подписки со status='active' AND expires_at < now и переводит в 'expired'.
    Пересчитывает role у затронутых пользователей.
    Запускать раз в час cron'ом.
    """
    now = datetime.now(timezone.utc)
    overdue = db.query(Subscription).filter(
        Subscription.status == "active",
        Subscription.expires_at < now,
    ).all()

    affected_users = set()
    for sub in overdue:
        sub.status = "expired"
        affected_users.add(sub.user_id)

    if affected_users:
        db.flush()
        for uid in affected_users:
            u = db.query(User).filter(User.id == uid).first()
            if u:
                sync_user_role(db, u)

    db.commit()
    log.info("expire_overdue: %d subscriptions expired, %d users updated",
             len(overdue), len(affected_users))
    return len(overdue)


# Повторы продления. Раньше крон дёргал карту каждый час всё окно (за 24ч до
# конца + grace после) — до ~72 списаний за 3 суток на одного клиента при
# отказе банка. Платёжные системы ограничивают повторы по одной карте (Visa —
# ~15 за 30 дней), за превышение штрафует эквайер. Теперь: не больше 3 попыток
# на одно продление, между попытками ≥23ч (23, а не 24 — запас на дрожание
# часового крона). Итог: за сутки до конца, в момент конца, через сутки после.
# Исключение — card-1: после NSF-отказа ГОДОВОГО месячный (другая, меньшая
# сумма) пробуем на следующем часе, без паузы; в лимит 3 он всё равно входит.
RENEW_MAX_ATTEMPTS = 3
RENEW_RETRY_GAP_HOURS = 23
# Сколько крон ещё пытается после конца доступа. 72ч: триал начинает списывать
# только в момент конца → попытки в +0, +23, +46ч; с 48ч третья влезала с
# запасом 2ч и терялась при паре пропущенных запусков крона.
RENEW_GRACE_HOURS = 72


def renewal_attempts(db: Session, sub: Subscription) -> list[Subscription]:
    """
    Неудачные попытки продлить `sub`, по возрастанию времени.

    Каждая попытка charge_recurrent оставляет свою строку Subscription того же
    user+tier с той же картой, созданную после продлеваемой: отказ банка →
    'failed' (или 'cancelled', если позже пришёл webhook об отмене). Удачная
    попытка становится 'active' и дальше продление закрывает Guard 1.
    """
    if sub.payment_method_id is None:
        return []
    return db.query(Subscription).filter(
        Subscription.user_id == sub.user_id,
        Subscription.tier == sub.tier,
        Subscription.id != sub.id,
        Subscription.payment_method_id == sub.payment_method_id,
        Subscription.status.in_(("failed", "cancelled")),
        Subscription.created_at > sub.created_at,
    ).order_by(Subscription.created_at.asc()).all()


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def next_renew_attempt_at(sub: Subscription, attempts: list) -> datetime | None:
    """
    Когда крон может сделать следующую попытку продлить `sub`, или None, если
    попыток больше не будет (лимит или следующая не влезает в окно grace).
    Пустой `attempts` — первая попытка разрешена сразу (вернёт datetime.min).
    """
    if len(attempts) >= RENEW_MAX_ATTEMPTS:
        return None
    if not attempts:
        return datetime.min.replace(tzinfo=timezone.utc)
    last = attempts[-1]
    at = _aware(last.created_at)
    # card-1: годовой отказал по NSF → месячный сразу, без паузы.
    if not (getattr(sub, "fallback_done", False) and getattr(last, "period", None) == "yearly"):
        at = at + timedelta(hours=RENEW_RETRY_GAP_HOURS)
    if sub.expires_at is not None and at >= _aware(sub.expires_at) + timedelta(hours=RENEW_GRACE_HOURS):
        return None
    return at


def _retry_blocked(sub: Subscription, attempts: list, now: datetime) -> str | None:
    """Причина пропустить попытку (лимит / рано / окно закрыто) или None, если можно списывать."""
    if len(attempts) >= RENEW_MAX_ATTEMPTS:
        return f"limit {len(attempts)}/{RENEW_MAX_ATTEMPTS}"
    at = next_renew_attempt_at(sub, attempts)
    if at is None:
        return "next attempt falls outside grace window"
    if now < at:
        return f"next attempt not before {at.isoformat()}"
    return None


# Сколько крон ждёт незакрытую форму оплаты, прежде чем перестать о ней
# спрашивать банк. Форма живёт час (tbank.checkout_form_ttl_minutes), но формы,
# открытые до этого изменения, жили сутки — отсюда 25ч.
CHECKOUT_WAIT_HOURS = 25
# Оплаченную форму обычно активирует webhook банка (он же приносит привязку
# карты для автопродления — GetState её не отдаёт). Крон активирует сам, только
# если форма старше этого срока: значит webhook потерялся.
CHECKOUT_WEBHOOK_GRACE_HOURS = 2

_CHECKOUT_DEAD_STATES = ("REJECTED", "CANCELED", "REVERSED", "DEADLINE_EXPIRED")
_CHECKOUT_REFUND_STATES = ("REFUNDED", "PARTIAL_REFUNDED")


def follow_up_condition():
    """
    Какая более новая подписка того же tier значит «этот уровень уже продлён»
    (Guard 1 в renew_expiring_subs и в письме-напоминании):
      - active — оплачена;
      - pending С payment_method_id — автосписание в полёте (СБП подтверждается
        не сразу), повторять нельзя.
    pending БЕЗ payment_method_id — форма оплаты, которую клиент открыл сам.
    Раньше она тоже считалась, и брошенная форма (висит в pending вечно)
    навсегда выключала автопродление. Теперь такие формы сверяет с банком
    _reconcile_open_checkouts.
    """
    return sa_or_(
        Subscription.status == "active",
        sa_and_(Subscription.status == "pending", Subscription.payment_method_id.isnot(None)),
    )


def checkout_state(status: str | None) -> str:
    """Статус платежа у банка → 'paid' | 'dead' | 'refunded' | 'open'."""
    st = (status or "").upper()
    if st == "CONFIRMED":
        return "paid"
    if st in _CHECKOUT_DEAD_STATES:
        return "dead"
    if st in _CHECKOUT_REFUND_STATES:
        return "refunded"
    return "open"  # NEW / FORM_SHOWED / AUTHORIZING / 3DS_CHECKING / AUTHORIZED / ...


def _reconcile_open_checkouts(db: Session, sub: Subscription, now: datetime) -> str | None:
    """
    Перед автосписанием: спросить банк про формы оплаты, которые клиент открыл
    сам и которые у нас ещё pending. Закрывает гонку «клиент платит на форме,
    а крон в эту же минуту списывает продление».

      оплачена          → ждём webhook банка, а если он потерялся — активируем
                          сами (активация выключит автопродление старой);
      отклонена/истекла → помечаем failed;
      ещё открыта или банк не ответил → возвращаем причину: продление
                          откладывается до следующего запуска крона.

    Возвращает причину отложить списание или None, если списывать можно.
    """
    cutoff = now - timedelta(hours=CHECKOUT_WAIT_HOURS)
    forms = db.query(Subscription).filter(
        Subscription.user_id == sub.user_id,
        Subscription.id != sub.id,
        Subscription.status == "pending",
        Subscription.is_trial.is_(False),
        Subscription.payment_method_id.is_(None),
        Subscription.yk_payment_id.isnot(None),
        Subscription.created_at > cutoff,
    ).order_by(Subscription.created_at.asc()).all()
    if not forms:
        return None

    user = db.query(User).filter(User.id == sub.user_id).first()
    if not user:
        return None
    provider = get_provider_for(user)
    if provider.name in ("stub", "tbank_demo") or not hasattr(provider, "verify_payment"):
        # stub — внешнего состояния нет; демо-терминал денег не принимает.
        return None

    wait: str | None = None
    for form in forms:
        try:
            info = provider.verify_payment(form.yk_payment_id)  # type: ignore[attr-defined]
        except Exception as e:
            log.warning("renew: GetState формы sub_%s упал: %s", form.id, e)
            info = None
        if info is None:
            wait = wait or f"форма оплаты sub_{form.id}: банк не ответил"
            continue
        state = checkout_state(info.get("Status"))
        if state == "open":
            wait = wait or f"форма оплаты sub_{form.id} ещё открыта ({info.get('Status')})"
            continue
        if state == "paid" and _aware(form.created_at) > now - timedelta(hours=CHECKOUT_WEBHOOK_GRACE_HOURS):
            wait = wait or f"форма оплаты sub_{form.id} оплачена, ждём webhook банка"
            continue
        try:
            amount = float(info.get("Amount", 0)) / 100.0  # копейки → рубли
        except (ValueError, TypeError):
            amount = None
        event = WebhookEvent(
            payment_id=form.yk_payment_id,
            event_type={"paid": "payment.succeeded", "refunded": "refund.succeeded"}.get(
                state, "payment.canceled"),
            payment_method=info.get("PaymentMethod") or "bank_card",
            amount=amount,
            provider_name=provider.name,
        )
        try:
            if state == "paid":
                if activate_from_webhook(db, event) is None:
                    # Оплачена, но активировать не вышло (сумма/проверка) —
                    # не списываем вслепую, разберёмся на следующем запуске.
                    wait = wait or f"форма оплаты sub_{form.id} оплачена, активация не прошла"
            else:
                cancel_by_webhook(db, event)
        except Exception as e:
            db.rollback()
            log.error("renew: сверка формы sub_%s упала: %s", form.id, e, exc_info=True)
            wait = wait or f"форма оплаты sub_{form.id}: ошибка сверки"
    db.refresh(sub)
    return wait


def renewal_terms(sub: Subscription) -> tuple[str, int, Decimal | float, int]:
    """Что спишет продление этой подписки: (plan_id, discount_pct, discount_rub, periods_left).

    Общая для renew_expiring_subs и письма-напоминания, чтобы сумма в письме
    совпадала со списанием.
    """
    charge_plan_id = sub.plan_id
    charge_discount = sub.discount_pct or 0
    charge_discount_rub = sub.discount_rub or 0
    # Сколько льготных продлений осталось, включая это. Старые записи
    # (до миграции 117) имеют discount_periods_left=0 → одно продление.
    periods_left = (sub.discount_periods_left or 1) if charge_discount else 0
    if sub.fallback_done:
        fb = monthly_fallback(sub.plan_id)
        if fb:
            charge_plan_id = fb.plan_id
            charge_discount = 0
            charge_discount_rub = 0
            periods_left = 0
    return charge_plan_id, charge_discount, charge_discount_rub, periods_left


def renew_expiring_subs(db: Session, hours_window: int = 24) -> dict:
    """
    Auto-renewal: для каждой active sub с привязанной картой (payment_method_id
    NOT NULL) и без cancelled_at, у которой expires_at < now + hours_window —
    запускаем charge_recurrent. Это создаёт новую sub того же plan_id и
    продлевает доступ.

    Защита от дублей:
    - Незакрытые формы оплаты клиента сверяем с банком (_reconcile_open_checkouts):
      оплаченную активируем, открытую ждём, брошенную закрываем.
    - Если для того же user + tier уже есть более новая оплаченная подписка
      или автосписание в полёте (follow_up_condition) — пропускаем.
    - payment_method.deleted_at IS NOT NULL — пропускаем (карта удалена)

    Запускать раз в час из orchestrator'а. Окно: от hours_window до конца
    доступа до RENEW_GRACE_HOURS после. Внутри окна — не больше RENEW_MAX_ATTEMPTS попыток
    с паузой ≥ RENEW_RETRY_GAP_HOURS (см. renewal_attempts / _retry_blocked).

    Возвращает {checked, renewed, failed, skipped}.
    """
    from api.models.payment_method import UserPaymentMethod  # avoid cycle при import

    now = datetime.now(timezone.utc)
    cutoff = now + timedelta(hours=hours_window)

    # Grace RENEW_GRACE_HOURS НАЗАД: если крон простоял >24ч (рестарт сервера, недоступность
    # T-Bank), подписка успевает истечь и expire_overdue (он идёт ПЕРЕД renew в
    # оркестраторе) переводит её в expired — строгий фильтр status='active'
    # оставлял клиента с валидной картой без единой попытки списания. Включаем
    # недавно-expired: Guard 1 ниже защищает от двойного продления.
    grace = now - timedelta(hours=RENEW_GRACE_HOURS)
    expiring = db.query(Subscription).filter(
        Subscription.status.in_(("active", "expired")),
        Subscription.cancelled_at.is_(None),
        Subscription.payment_method_id.isnot(None),
        Subscription.expires_at > grace,
        Subscription.expires_at < cutoff,
    ).all()

    summary = {"checked": 0, "renewed": 0, "failed": 0, "skipped": 0}
    if not expiring:
        return summary

    log.info("renew_expiring_subs: found %d candidates (window=%dh)", len(expiring), hours_window)

    for sub in expiring:
        summary["checked"] += 1

        # Триал: заряжаем ТОЛЬКО по факту окончания (expires_at <= now), а НЕ за
        # 24ч вперёд (как платные продления) — иначе спишем раньше конца
        # бесплатного периода. expire_overdue идёт перед renew, grace ниже
        # ловит недавно-истёкший триал → конвертация в течение ~1ч после конца.
        if sub.is_trial and sub.expires_at and sub.expires_at > now:
            summary["skipped"] += 1
            continue

        # Guard 1 (анти-double-charge): дедуп по TIER, а не по plan_id. После
        # card-1 fallback follow-up имеет ДРУГОЙ plan_id (tier_monthly вместо
        # tier_yearly) — матч по plan_id его бы не увидел → крон списал бы год
        # ПОВЕРХ уже успешного месяца. Любая более новая pending/active подписка
        # того же tier = «этот уровень уже продлили» → skip.
        #
        # Перед ним — сверка с банком незакрытых форм оплаты клиента: оплаченную
        # активируем (тогда Guard 1 / cancelled_at ниже остановят продление),
        # ещё открытую ждём до следующего часа, брошенную закрываем.
        wait_reason = _reconcile_open_checkouts(db, sub, now)
        if wait_reason:
            log.info("renew: sub_%s skip — %s", sub.id, wait_reason)
            summary["skipped"] += 1
            continue
        if sub.cancelled_at is not None:
            log.info("renew: sub_%s skip — автопродление выключено новой покупкой", sub.id)
            summary["skipped"] += 1
            continue

        existing_renewal = db.query(Subscription).filter(
            Subscription.user_id == sub.user_id,
            Subscription.tier == sub.tier,
            Subscription.id != sub.id,
            follow_up_condition(),
            Subscription.created_at > sub.created_at,
        ).first()
        if existing_renewal:
            log.info(
                "renew: sub_%s skip — already has follow-up sub_%s (tier=%s)",
                sub.id, existing_renewal.id, sub.tier,
            )
            summary["skipped"] += 1
            continue

        # Лимит повторов: ≤3 попытки на продление, пауза ≥23ч между ними.
        blocked = _retry_blocked(sub, renewal_attempts(db, sub), now)
        if blocked:
            log.info("renew: sub_%s skip — %s", sub.id, blocked)
            summary["skipped"] += 1
            continue

        # Карта существует и не удалена?
        pm = db.query(UserPaymentMethod).filter(
            UserPaymentMethod.id == sub.payment_method_id
        ).first()
        if not pm or pm.deleted_at is not None:
            log.warning(
                "renew: sub_%s skip — payment_method %s deleted/missing",
                sub.id, sub.payment_method_id,
            )
            summary["skipped"] += 1
            continue

        user = db.query(User).filter(User.id == sub.user_id).first()
        if not user:
            summary["skipped"] += 1
            continue

        # Card-1: если годовой уже окончательно провалился по NSF (fallback_done)
        # — списываем МЕСЯЧНЫЙ план того же tier, а не годовой. Retention-скидку,
        # рассчитанную под годовую цену, на месяц НЕ переносим (discount=0).
        charge_plan_id, charge_discount, charge_discount_rub, periods_left = renewal_terms(sub)

        try:
            # discount: retention-скидка истекающей подписки идёт в это
            # продление; если льготных продлений больше одного, новая запись
            # наследует скидку с периодом на 1 меньше (carry_periods).
            result = charge_recurrent(
                db, user, charge_plan_id, pm,
                discount_pct=charge_discount,
                discount_rub=charge_discount_rub,
                carry_periods=max(periods_left - 1, 0),
            )
            if result.get("ok"):
                summary["renewed"] += 1
                log.info(
                    "renew: sub_%s OK → new sub_%s for user_%s plan=%s%s",
                    sub.id, result.get("subscription_id"), user.id, charge_plan_id,
                    " (monthly fallback)" if sub.fallback_done else "",
                )
                # Триал сконвертирован в платную строку → закрываем триал-строку
                # ТЕРМИНАЛЬНО (cancelled_at), чтобы она НАВСЕГДА выпала из
                # expiring-запроса и не списалась повторно, если платная строка
                # позже уйдёт из active/pending (возврат). Не полагаемся на Guard 1
                # (ревью #1). Касается ТОЛЬКО is_trial — платные не трогаем.
                if sub.is_trial and sub.cancelled_at is None:
                    sub.cancelled_at = now
                    db.commit()
            else:
                summary["failed"] += 1
                kind = result.get("failure_kind")
                err32 = (str(result.get("error_code"))[:32]
                         if result.get("error_code") is not None else None)
                # Card-1 (N=1): ПЕРВЫЙ NSF-отказ ГОДОВОГО → переключаем подписку на
                # месячный того же tier. Сам месячный спишется на СЛЕДУЮЩЕМ запуске
                # крона, без паузы 23ч (см. next_renew_attempt_at): годовой отказ —
                # попытка 1 из RENEW_MAX_ATTEMPTS, месячному остаются 2. fallback_done ставим ДО любого
                # месячного списания: терминальный маркер, чтобы (а) renew больше
                # не дёргал год, (б) поздний webhook по годовому PaymentId не
                # реанимировал годовую подписку (см. activate_from_webhook).
                if (kind == "nsf" and not sub.fallback_done
                        and sub.period == "yearly" and monthly_fallback(sub.plan_id)):
                    sub.fallback_done = True
                    sub.renewal_last_error = err32
                    db.commit()
                    log.warning(
                        "renew: sub_%s yearly NSF (code=%s) → switch to monthly fallback (next cycle)",
                        sub.id, result.get("error_code"),
                    )
                else:
                    sub.renewal_last_error = err32
                    db.commit()
                    log.warning(
                        "renew: sub_%s FAILED user_%s kind=%s: %s",
                        sub.id, user.id, kind, result.get("message"),
                    )
        except Exception as e:
            summary["failed"] += 1
            log.error("renew: sub_%s exception: %s", sub.id, e, exc_info=True)

    log.info("renew_expiring_subs summary: %s", summary)
    return summary


# ═══════════════════════════════════════════════════════════════════════════════
#  5. Для UI — текущий статус пользователя
# ═══════════════════════════════════════════════════════════════════════════════

def current_subscription(db: Session, user: User) -> Subscription | None:
    """Активная подписка пользователя (или None если Free)."""
    now = datetime.now(timezone.utc)
    return db.query(Subscription).filter(
        Subscription.user_id == user.id,
        Subscription.status == "active",
        Subscription.expires_at > now,
    ).order_by(Subscription.expires_at.desc()).first()


def subscription_history(db: Session, user: User, limit: int = 20) -> list[Subscription]:
    """
    Последние N подписок пользователя для ProfilePage → История платежей.

    Фильтрация:
    - Все «конечные» статусы (active/expired/refunded/failed/cancelled) — всегда
    - pending — только если создан в последний час (юзер прямо сейчас платит,
      webhook ещё не пришёл). Старые pending'и — это брошенные checkout'ы
      («открыл форму, закрыл вкладку») и в истории не показываются.
    """
    pending_cutoff = datetime.now(timezone.utc) - timedelta(hours=1)
    return db.query(Subscription).filter(
        Subscription.user_id == user.id,
        sa_or_(
            Subscription.status != "pending",
            Subscription.created_at > pending_cutoff,
        ),
    ).order_by(Subscription.created_at.desc()).limit(limit).all()


# ═══════════════════════════════════════════════════════════════════════════════
#  6. Sync pending — fallback на случай задержки/отсутствия webhook
# ═══════════════════════════════════════════════════════════════════════════════

def _provider_for_sub(db: Session, sub: Subscription):
    """
    Провайдер, через которого шёл платёж подписки: по pm.provider, если
    подписка привязана к payment_method; иначе — по юзер-роутингу (checkout
    этого юзера шёл бы туда же). Нужен для refund при двух живых провайдерах.
    """
    if sub.payment_method_id:
        pm = db.query(UserPaymentMethod).filter(
            UserPaymentMethod.id == sub.payment_method_id
        ).first()
        if pm is not None and pm.provider:
            return get_provider_by_name(pm.provider)
    return get_provider_for_user(sub.user_id)


def refund_subscription(
    db: Session,
    sub: Subscription,
    amount: float | None = None,
    reason: str | None = None,
) -> dict:
    """
    Инициирует возврат денег за подписку через провайдера.

    Логика:
    1. Зовём provider.refund(payment_id, amount). T-Bank /v2/Cancel:
       - AUTHORIZED → reverse (холд снят, ничего не списано)
       - CONFIRMED  → refund (возврат на карту, до 7 дней зачисление)
       - Если amount меньше списанного → частичный возврат
    2. Если провайдер ОК — сразу обновляем status в БД (не ждём webhook):
       - 'active'  → 'refunded'
       - 'pending' → 'cancelled' (платёж не успел подтвердиться)
    3. sync_user_role пересчитает users.role — если у user'а больше нет
       активных подписок более высокого tier'а, role понизится

    Возвращает {ok, status, refunded_amount, message}.
    Если провайдер вернул False — оставляем sub без изменений.
    """
    provider = _provider_for_sub(db, sub)

    if provider.name == "stub":
        # Stub — просто маркируем refunded, без обращения наружу
        sub.status = "refunded"
        sub.cancelled_at = datetime.now(timezone.utc)
        db.flush()
        user = db.query(User).filter(User.id == sub.user_id).first()
        if user:
            sync_user_role(db, user)
        db.commit()
        return {"ok": True, "status": "refunded", "refunded_amount": sub.amount, "message": "stub refund"}

    if not sub.yk_payment_id:
        return {"ok": False, "status": sub.status, "message": "no payment_id"}

    ok = False
    try:
        ok = provider.refund(sub.yk_payment_id, amount=amount)  # type: ignore[attr-defined]
    except Exception as e:
        log.error("refund_subscription sub=%s provider.refund failed: %s", sub.id, e)
        return {"ok": False, "status": sub.status, "message": str(e)}

    if not ok:
        return {
            "ok": False,
            "status": sub.status,
            "message": "Провайдер отклонил возврат (см. логи)",
        }

    # Провайдер принял запрос — обновляем БД
    prev_status = sub.status
    if sub.status == "active":
        sub.status = "refunded"
        db.flush()
        _restore_converted(db, sub, datetime.now(timezone.utc))
    elif sub.status == "pending":
        sub.status = "cancelled"
    # для refunded/cancelled/expired/failed — не трогаем

    sub.cancelled_at = datetime.now(timezone.utc)
    db.flush()

    user = db.query(User).filter(User.id == sub.user_id).first()
    if user:
        sync_user_role(db, user)
    db.commit()

    log.info(
        "refund_subscription sub=%s user=%s: %s → %s (amount=%s, reason=%r)",
        sub.id, sub.user_id, prev_status, sub.status, amount or "FULL", reason,
    )
    return {
        "ok": True,
        "status": sub.status,
        "refunded_amount": amount if amount is not None else sub.amount,
        "message": "Возврат инициирован у Т-Банка (до 7 дней зачисления)",
    }


def sync_pending_for_user(
    db: Session,
    user: User,
    max_age_minutes: int = 60,
) -> dict:
    """
    Спрашивает провайдера актуальный статус для:
    - pending sub'ов user'а младше max_age_minutes — активируем CONFIRMED,
      отменяем REJECTED/CANCELED/REVERSED/DEADLINE_EXPIRED.
    - active sub'ов user'а — проверяем не были ли они REFUNDED у провайдера
      (refund могли инициировать через кабинет T-Bank, не через наш API).
      Если REFUNDED → status='refunded', sync_user_role понизит роль.

    Используется когда webhook задерживается или вообще не пришёл (URL
    не зарегистрирован у провайдера, проблемы с сетью). Идемпотентно.

    Возвращает summary {activated, cancelled, skipped, checked}.
    """
    # Роутинг как на checkout: новые юзеры — демо-терминал, тест-юзеры ЮKassa
    # поллятся в ЮKassa.
    provider = get_provider_for(user)
    summary = {"activated": 0, "cancelled": 0, "skipped": 0, "checked": 0}

    # Stub провайдер не имеет внешнего state — нет смысла верифицировать.
    if provider.name == "stub":
        return summary

    cutoff = datetime.now(timezone.utc) - timedelta(minutes=max_age_minutes)
    # pending OR active (для подхвата REFUNDED через кабинет провайдера).
    # active без yk_payment_id (например invite-redeem подписки) исключаем —
    # их нечего сверять, они не от провайдера.
    subs = db.query(Subscription).filter(
        Subscription.user_id == user.id,
        Subscription.status.in_(["pending", "active"]),
        Subscription.yk_payment_id.isnot(None),
        # Триал-строки исключаем явно: у них yk_payment_id=NULL (RequestKey лежит в
        # trial_request_key), поэтому они и так не попадают, но фильтр —
        # defense-in-depth против ложной отмены триала через GetState (ревью #4/#9).
        Subscription.is_trial.is_(False),
        # pending — узкое окно; active — без ограничения, проверяем все
        # (refund может прийти через месяц после оплаты).
        sa_or_(
            Subscription.status != "pending",
            Subscription.created_at >= cutoff,
        ),
    ).all()
    pending = subs

    for sub in pending:
        summary["checked"] += 1
        info = provider.verify_payment(sub.yk_payment_id) if sub.yk_payment_id else None  # type: ignore[attr-defined]
        if not info:
            summary["skipped"] += 1
            continue

        # Маппинг провайдер-специфичных статусов в наш event_type
        event_type: str | None = None
        amount: float | None = None
        method: str | None = None

        # yookassa.verify_payment нормализует ответ к той же форме, что tbank
        # ({"Status", "Amount" в копейках, "PaymentMethod"}) — ветка общая.
        if provider.name in ("tbank", "tbank_demo", "yookassa"):
            status = info.get("Status", "").upper()
            if provider.name == "tbank_demo":
                # Демо-терминал: любой исход трактуем как неоплату — подписки
                # по нему не бывает, а pending не должен висеть час.
                event_type = "payment.canceled"
            elif status == "CONFIRMED":
                event_type = "payment.succeeded"
            elif status in ("REJECTED", "CANCELED", "REVERSED", "DEADLINE_EXPIRED"):
                event_type = "payment.canceled"
            elif status in ("REFUNDED", "PARTIAL_REFUNDED"):
                event_type = "refund.succeeded"
            # Иначе NEW/AUTHORIZED/*_ING — оставляем pending
            try:
                amount = float(info.get("Amount", 0)) / 100.0  # копейки → рубли
            except (ValueError, TypeError):
                amount = None
            method = info.get("PaymentMethod") or "bank_card"

        if not event_type:
            summary["skipped"] += 1
            continue

        # Формируем синтетический WebhookEvent и проводим через стандартный flow.
        # activate_from_webhook сам делает _verify_with_provider повторно —
        # двойная проверка, но это безопасно и быстро.
        from api.billing.provider import WebhookEvent
        event = WebhookEvent(
            payment_id=sub.yk_payment_id,  # type: ignore[arg-type]
            event_type=event_type,
            payment_method=method,
            amount=amount,
            # Без provider_name activate_from_webhook верифицировал бы платёж
            # ЮKassa через T-Bank GetState → ложный отказ активации.
            provider_name=provider.name,
        )

        try:
            if event_type == "payment.succeeded":
                if activate_from_webhook(db, event):
                    summary["activated"] += 1
            else:
                if cancel_by_webhook(db, event):
                    summary["cancelled"] += 1
        except Exception as e:
            log.error("sync_pending_for_user sub=%s failed: %s", sub.id, e)
            summary["skipped"] += 1

    if summary["activated"] or summary["cancelled"]:
        log.info(
            "sync_pending_for_user user=%s: %s",
            user.id, summary,
        )
    return summary


# ═══════════════════════════════════════════════════════════════════════════════
#  7. Charge recurrent — списать с сохранённой карты (auto-renewal + test #6)
# ═══════════════════════════════════════════════════════════════════════════════

def apply_renewal_discount(
    base_amount: float | Decimal,
    discount_pct: int = 0,
    discount_rub: Decimal | float = 0,
) -> float | Decimal:
    """Сумма списания продления с retention-скидкой (общая для списания и письма).

    Без скидки возвращает base_amount как есть (тип не меняем).
    """
    rub_off = Decimal(str(discount_rub or 0))
    if rub_off > 0:
        # Годовой «месяц в подарок»: точная сумма в рублях. Если вычет съел бы
        # всю цену (тест-цена 3 ₽), списываем без скидки, а не 0 или минус.
        base = Decimal(str(base_amount))
        if base > rub_off:
            return (base - rub_off).quantize(Decimal("0.01"))
        return base_amount
    if discount_pct and 0 < discount_pct < 100:
        return (
            Decimal(str(base_amount)) * (100 - discount_pct) / 100
        ).quantize(Decimal("0.01"))
    return base_amount


def charge_recurrent(
    db: Session,
    user: User,
    plan_id: str,
    payment_method: UserPaymentMethod,
    discount_pct: int = 0,
    carry_periods: int = 0,
    discount_rub: Decimal | float = 0,
    amount_override: float | None = None,
    promo_code: str | None = None,
) -> dict:
    """
    Списать с сохранённой карты по plan_id — auto-renewal flow.

    amount_override / promo_code — только для ПЕРВОГО списания по СБП-привязке
    (poll_sbp_binding): покупка по цене акции. Продления их не передают и идут
    по полной цене плана.

    carry_periods > 0 — скидка discount_pct переходит на новую запись, чтобы
    и следующее продление прошло со скидкой (retention на несколько месяцев).

    Шаги:
    1. Проверки: payment_method принадлежит user'у, не удалён, plan валиден
    2. Создаём Subscription(pending) — для аудита
    3. provider.charge(amount, rebill_id) → провайдер делает Init + Charge
       без участия юзера (T-Bank списывает мгновенно, без 3DS)
    4. Если CONFIRMED → activate_from_webhook (синтетический WebhookEvent)
       → подписка active, role обновлена, payment_method.last_used_at = now
    5. Если REJECTED → cancel_by_webhook → status='failed'

    Возвращает {ok, status, subscription_id, payment_id, message?}.

    Используется:
    - Admin endpoint /api/billing/admin/charge_recurrent (для теста #6)
    - Auto-renewal cron в orchestrator (будет позже)
    """
    if payment_method.user_id != user.id:
        raise ValueError("payment_method не принадлежит этому user'у")
    if payment_method.deleted_at is not None:
        raise ValueError("payment_method удалён")

    plan = get_plan(plan_id)
    if not plan:
        raise ValueError(f"Unknown plan_id: {plan_id}")

    # Retention-скидка: применяется к ЭТОМУ списанию (1 период). discount_pct
    # приходит из истекающей подписки; новая запись ниже создаётся с
    # discount_pct=0 (default) → скидка одноразовая, дальше полная цена.
    # T-Bank принимает любую сумму >0, чек 54-ФЗ бьётся на эту же сумму
    # (tbank.charge → _build_receipt(amount)).
    # plan.amount — float (plans.py), у float нет .quantize(): без конверсии в
    # Decimal первое же продление с retention-скидкой падало AttributeError →
    # клиент не списывался и молча терял доступ.
    # Тест-цена (BILLING_TEST_USER_IDS) действует и на продлении — иначе первое
    # списание 3₽, а следующее уже 2900₽ и тест рекуррента стоит как боевой.
    base_amount = test_price_for(
        user, amount_override if amount_override is not None else plan.amount
    )
    effective_amount = apply_renewal_discount(base_amount, discount_pct, discount_rub)
    rub_off = Decimal(str(discount_rub or 0))  # нужен ниже: carry и описание платежа

    # Продление идёт через провайдера ПРИВЯЗКИ (pm.provider), не через
    # глобальный дефолт: T-Bank-карты продлеваются в T-Bank, ЮKassa — в ЮKassa.
    provider = get_provider_by_name(payment_method.provider)
    # Ветвление card/СБП: карта → /v2/Charge(RebillId), СБП → ChargeQr(AccountToken).
    is_sbp = (payment_method.method_type == "sbp")
    needed = "charge_qr" if is_sbp else "charge"
    if not hasattr(provider, needed):
        raise RuntimeError(f"Provider {provider.name} не поддерживает рекурренты ({needed})")

    # 1. Sub(pending)
    sub = Subscription(
        user_id=user.id,
        tier=plan.tier,
        period=plan.period,
        plan_id=plan.plan_id,
        amount=effective_amount,
        currency="RUB",
        status="pending",
        payment_method_id=payment_method.id,
        # Остаток retention-скидки на следующие продления (см. carry_periods).
        discount_pct=discount_pct if (discount_pct and carry_periods > 0) else 0,
        discount_periods_left=carry_periods if discount_pct else 0,
        discount_rub=rub_off if (rub_off > 0 and carry_periods > 0) else 0,
    )
    db.add(sub)
    db.flush()
    _set_sale_fields(db, sub, promo_code=promo_code)

    # 2. Init + Charge через провайдера
    # customer_key: T-Bank требует ТУ ЖЕ связку CustomerKey+RebillId что и при
    # первом платеже. Сохранён в pm.customer_key. Fallback на str(user.id)
    # для старых записей (до 2026-05) где customer_key не сохранялся.
    # customer_email: для Receipt-блока (54-ФЗ). Терминал-с-фискализацией без
    # Receipt вернёт 309 «expected.receipt». Берём из user.email.
    charge_kwargs = dict(
        amount=effective_amount,
        currency="RUB",
        description=f"{plan.title} — auto-renewal user #{user.id}" + (f" (скидка {rub_off} ₽)" if rub_off > 0 else f" (скидка {discount_pct}%)" if discount_pct else ""),
        customer_key=payment_method.customer_key or str(user.id),
        customer_email=user.email,
        metadata={
            "user_id": str(user.id),
            "subscription_id": str(sub.id),
            "plan_id": plan.plan_id,
            "auto_renewal": "1",
        },
    )
    try:
        if is_sbp:
            result = provider.charge_qr(  # type: ignore[attr-defined]
                account_token=payment_method.account_token,
                bank_member_id=payment_method.bank_member_id,
                **charge_kwargs,
            )
        else:
            result = provider.charge(  # type: ignore[attr-defined]
                rebill_id=payment_method.rebill_id, **charge_kwargs
            )
    except Exception as e:
        sub.status = "failed"
        db.commit()
        log.error("charge_recurrent failed for sub=%s: %s", sub.id, e)
        return {
            "ok": False,
            "status": "failed",
            "subscription_id": sub.id,
            "message": str(e),
            # Сетевой/Init-фейл/таймаут — структурированного кода нет, деньги
            # МОГЛИ уйти. НЕ 'nsf' → card-1 fallback НЕ срабатывает (безопасно).
            "failure_kind": "unknown",
        }

    sub.yk_payment_id = result["payment_id"]
    db.flush()

    # 3. Активация или fail
    if result.get("success") and result.get("status") == "CONFIRMED":
        event = WebhookEvent(
            payment_id=result["payment_id"],
            event_type="payment.succeeded",
            payment_method="sbp" if is_sbp else "bank_card",
            amount=result.get("amount"),
        )
        activated = activate_from_webhook(db, event)
        # last_used_at обновится через _upsert_payment_method? Нет — там path
        # только когда RebillId в event. Charge webhook не присылает RebillId
        # (карта уже привязана). Обновляем вручную.
        payment_method.last_used_at = datetime.now(timezone.utc)
        db.commit()
        return {
            "ok": True,
            "status": "active",
            "subscription_id": sub.id,
            "payment_id": result["payment_id"],
            "tier": activated.tier if activated else plan.tier,
            "expires_at": activated.expires_at.isoformat() if activated and activated.expires_at else None,
            "message": "Списание прошло, подписка активирована",
        }
    elif result.get("pending"):
        # СБП-списание async и ещё не дожато до CONFIRMED. Оставляем sub в pending
        # (yk_payment_id уже проставлен) — webhook CONFIRMED активирует её позже
        # через activate_from_webhook. Renew-крон не перепродлит: дедуп по pending-
        # подписке того же tier. НЕ помечаем failed (деньги могут списаться).
        db.commit()
        log.info("charge_recurrent: sub=%s СБП-списание PENDING (pid=%s) — ждём webhook",
                 sub.id, result.get("payment_id"))
        return {
            "ok": False,
            "status": "pending",
            "subscription_id": sub.id,
            "payment_id": result.get("payment_id"),
            "message": "СБП-списание в обработке",
            "failure_kind": "pending",
        }
    else:
        # REJECTED / AUTHORIZED (ждёт) / etc — помечаем sub failed
        sub.status = "failed"
        sub.cancelled_at = datetime.now(timezone.utc)
        db.commit()
        return {
            "ok": False,
            "status": result.get("status", "failed"),
            "subscription_id": sub.id,
            "payment_id": result.get("payment_id"),
            "message": result.get("message", "Списание отклонено банком"),
            "error_code": result.get("error_code"),
            # 'nsf' (недостаточно средств) → card-1 fallback; иначе 'other'.
            "failure_kind": result.get("failure_kind", "other"),
        }


# ═══════════════════════════════════════════════════════════════════════════════
#  7a. СБП-ПРИВЯЗКА СЧЁТА (Вариант №1 T-Bank): сначала привязка, потом деньги
# ═══════════════════════════════════════════════════════════════════════════════

# Сколько живёт незавершённая заявка на привязку. Юзер ушёл в банк и не вернулся
# — через этот срок заявка гасится, чтобы не висела в «binding» вечно.
SBP_BINDING_TTL_MINUTES = 30


def start_sbp_binding(
    db: Session, user: User, plan_id: str, data_type: str = "PAYLOAD",
    source: dict | None = None,
    consent: bool | None = None,
    consent_ip: str | None = None,
    switch_down: bool = False,
) -> dict:
    """
    Шаг 1: заявка на привязку счёта по СБП. Денег НЕ двигает.

    Создаёт Subscription(status='binding') — промежуточное состояние «счёт ещё
    не привязан, не оплачено» — и зовёт AddAccountQr. Юзер подтверждает привязку
    в приложении банка, дальше фронт опрашивает poll_sbp_binding, который и
    делает первое списание.

    data_type: 'PAYLOAD' — ссылка sub.nspk.ru (телефон: открываем банк прямо),
              'IMAGE'   — готовая картинка QR от банка (десктоп: сканируем).
    Форма выбирается ДО запроса: одна заявка = одна форма, а вторую создавать
    нельзя — подтверждение новой привязки гасит предыдущую.

    Возвращает {subscription_id, request_key, payload, data_type, plan_id, tier, amount}.
    """
    plan = get_plan(plan_id)
    if not plan:
        raise ValueError(f"Unknown plan_id: {plan_id}")
    assert_can_purchase(db, user, plan, switch_down=switch_down)

    provider = get_provider_for(user)
    if not hasattr(provider, "add_account_qr"):
        raise ValueError("Привязка счёта по СБП сейчас недоступна")

    # Привязка счёта — это и есть согласие на будущие списания: без него заявку
    # в банк не отправляем (None — старый фронт, см. check_autopay_consent).
    consent_given = check_autopay_consent(consent)

    # Гасим прошлые незавершённые заявки этого юзера: иначе их RequestKey'и
    # копятся, а подтверждение новой привязки делает старые INACTIVE.
    for stale in db.query(Subscription).filter(
        Subscription.user_id == user.id,
        Subscription.status == "binding",
    ).all():
        stale.status = "failed"
        stale.sbp_request_key = None

    sub = Subscription(
        user_id=user.id,
        tier=plan.tier,
        period=plan.period,
        plan_id=plan.plan_id,
        amount=test_price_for(user, checkout_offer(db, user, plan)["amount"]),
        currency="RUB",
        status="binding",
        yk_method="sbp",
        **(source or {}),
    )
    db.add(sub)
    db.flush()
    _save_autopay_consent(db, sub, consent_given, consent_ip)

    res = provider.add_account_qr(  # type: ignore[attr-defined]
        customer_key=str(user.id),
        description=f"{plan.title} — подписка Фрейм",
        data_type="IMAGE" if data_type == "IMAGE" else "PAYLOAD",
    )
    if not res or not res.get("request_key"):
        sub.status = "failed"
        db.commit()
        raise RuntimeError("Банк не принял заявку на привязку счёта")

    sub.sbp_request_key = res["request_key"]
    db.commit()
    log.info(
        "start_sbp_binding: sub=%s user=%s plan=%s request_key=%s",
        sub.id, user.id, plan.plan_id, sub.sbp_request_key,
    )
    return {
        "subscription_id": sub.id,
        "request_key": sub.sbp_request_key,
        "payload": res.get("data"),
        "data_type": "IMAGE" if data_type == "IMAGE" else "PAYLOAD",
        "plan_id": plan.plan_id,
        "tier": plan.tier,
        "amount": float(sub.amount),
    }


def _bound_binding_outcome(db: Session, sub: Subscription) -> dict:
    """Итог первого списания для заявки, уже переведённой в 'bound'.

    charge_recurrent создаёт отдельную подписку на ту же привязку после заявки:
    active → списано; pending → СБП ещё дожимается (ждём webhook);
    failed/нет записи → списание не прошло.
    """
    follow = (
        db.query(Subscription)
        .filter(
            Subscription.user_id == sub.user_id,
            Subscription.payment_method_id == sub.payment_method_id,
            Subscription.id > sub.id,
        )
        .order_by(Subscription.id.asc())
        .first()
    )
    if follow is None or follow.status in ("failed", "cancelled"):
        return {
            "status": "failed",
            "payment_method_id": sub.payment_method_id,
            "message": "Счёт привязан, но оплатить не удалось. Попробуйте ещё раз.",
        }
    if follow.status in ("active", "expired"):  # expired — оплачена, но срок уже прошёл
        return {
            "status": "charged",
            "subscription_id": follow.id,
            "tier": follow.tier,
            "expires_at": follow.expires_at.isoformat() if follow.expires_at else None,
        }
    return {"status": "waiting"}


def poll_sbp_binding(db: Session, user: User, subscription_id: int) -> dict:
    """
    Шаг 2: узнать, подтвердил ли юзер привязку, и если да — списать.

    Статусы ответа (их читает фронт):
      waiting  — банк ещё не подтвердил привязку, опрашивать дальше
      charged  — привязка есть, первое списание прошло, подписка активна
      failed   — привязка есть, но списание не прошло (message — почему)
      expired  — заявка протухла / банк отклонил привязку

    Первое списание идёт тем же charge_recurrent, что и все продления — один
    путь вместо двух (ради этого и переезжали на AddAccountQr).
    """
    sub = db.get(Subscription, subscription_id)
    if not sub or sub.user_id != user.id:
        raise ValueError("Заявка на привязку не найдена")

    if sub.status == "bound":
        # Привязка уже отыграла, списание делал прошлый запрос. Его ответ мог не
        # дойти: на телефоне вкладка спит, пока юзер в приложении банка (24.11.2026
        # деньги списались, а экран ждал вечно — фронт не знал статуса 'bound').
        # Итог берём из подписки, которую создал charge_recurrent.
        return _bound_binding_outcome(db, sub)
    if sub.status != "binding":
        # Уже дообработана (или погашена) — отдаём финальное состояние.
        return {"status": "expired" if sub.status == "failed" else sub.status}

    provider = get_provider_for(user)
    st = provider.get_account_qr_state(sub.sbp_request_key) if sub.sbp_request_key else None  # type: ignore[attr-defined]
    state = (st or {}).get("status")
    token = (st or {}).get("account_token")
    bank = (st or {}).get("bank_member_id")

    if state == "ACTIVE" and token:
        ev = WebhookEvent(
            payment_id=sub.yk_payment_id or "",
            event_type="payment.succeeded",
            payment_method="sbp",
            account_token=str(token),
            bank_member_id=str(bank) if bank else None,
            customer_key=str(user.id),
            provider_name=provider.name,
        )
        pm = _upsert_payment_method(db, user.id, ev)
        if not pm:
            sub.status = "failed"
            db.commit()
            return {"status": "failed", "message": "Не удалось сохранить привязку счёта"}

        # Заявка отыграла: сама она подпиской не становится, реальную создаёт
        # charge_recurrent — так первое списание и продления идут одним кодом.
        sub.status = "bound"
        sub.payment_method_id = pm.id
        sub.sbp_request_key = None
        db.commit()

        try:
            # Первое списание по СБП — та же покупка, что и на форме: цена
            # акции и её метка считаются заново, на момент списания.
            first_plan = get_plan(sub.plan_id)
            first_offer = checkout_offer(db, user, first_plan) if first_plan else None
            promo = first_offer["promo_code"] if first_offer else None
            result = charge_recurrent(
                db, user, sub.plan_id, pm,
                amount_override=first_offer["amount"] if promo else None,
                promo_code=promo,
            )
        except Exception as e:  # провайдер лёг / сеть
            log.error("poll_sbp_binding: charge_qr упал sub=%s: %s", sub.id, e)
            return {
                "status": "failed",
                "payment_method_id": pm.id,
                "message": "Счёт привязан, но списание не прошло. Попробуйте ещё раз.",
            }

        # Согласие клиент дал на заявке; подписку (и строку для спора) создало
        # списание — переносим на неё, при любом исходе списания.
        _copy_autopay_consent(db, sub.id, result.get("subscription_id"))

        if result.get("ok"):
            return {
                "status": "charged",
                "subscription_id": result.get("subscription_id"),
                "tier": result.get("tier"),
                "expires_at": result.get("expires_at"),
            }
        # Текст провайдера («ChargeQr REJECTED») юзеру показывать нельзя —
        # проверено вживую на счёте с нулевым остатком. Отдаём человеческое
        # сообщение, техническое остаётся в логах.
        human = (
            "Счёт привязан, но оплатить не удалось: банк отклонил списание. "
            "Проверьте остаток на счёте и попробуйте ещё раз."
        )
        if result.get("failure_kind") == "nsf":
            human = (
                "Счёт привязан, но на нём недостаточно средств. "
                "Пополните счёт и попробуйте ещё раз."
            )
        log.warning(
            "poll_sbp_binding: первое списание не прошло sub=%s pm=%s: %s",
            sub.id, pm.id, result.get("message"),
        )
        return {
            "status": "failed",
            "payment_method_id": pm.id,
            "failure_kind": result.get("failure_kind"),
            "message": human,
        }

    # Привязка отклонена или заявка протухла.
    age = datetime.now(timezone.utc) - (sub.created_at or datetime.now(timezone.utc))
    if state in ("INACTIVE", "REJECTED") or age > timedelta(minutes=SBP_BINDING_TTL_MINUTES):
        sub.status = "failed"
        sub.sbp_request_key = None
        db.commit()
        return {"status": "expired"}

    return {"status": "waiting"}


# ═══════════════════════════════════════════════════════════════════════════════
#  7b. RECONCILER СБП-привязок — дотягивание AccountToken после оплаты
# ═══════════════════════════════════════════════════════════════════════════════

def resolve_sbp_bindings(db: Session, max_age_minutes: int = 30) -> dict:
    """
    Для СБП-подписок с sbp_request_key, но без payment_method_id — тянет статус
    привязки счёта через GetAddAccountQrState и:
      - ACTIVE → сохраняет AccountToken+BankMemberId в user_payment_methods,
        линкует к подписке → автопродление включено.
      - INACTIVE/REJECTED или старше max_age (give-up) → пробуем переиспользовать
        ПРОШЛУЮ живую заряжаемую СБП-привязку юзера (кейс «вернувшийся уже-
        привязанный»: банк не переспрашивает привязку → новый ключ висит
        PROCESSING, но старый токен всё ещё ACTIVE). Нашли → линкуем, автопродление
        сохранено; нет → подписка РАЗОВАЯ. В обоих случаях чистим sbp_request_key.
        НЕ ошибка («оплатил, не привязал»).
      - PROCESSING и не старо → ждём следующий цикл.

    Запускать из orchestrator каждые ~15 мин (run_expire_only). Возвращает счётчики.

    Это шаги 3-5 сценария autopay T-Bank (Вариант №2): надёжный способ получить
    AccountToken (вместо ненадёжного webhook о привязке).
    """
    provider = get_payment_provider()
    summary = {"checked": 0, "bound": 0, "reused": 0, "gave_up": 0, "pending": 0}
    if not hasattr(provider, "get_account_qr_state"):
        return summary

    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=max_age_minutes)

    subs = db.query(Subscription).filter(
        Subscription.sbp_request_key.isnot(None),
        Subscription.payment_method_id.is_(None),
        # status='binding' — это заявки нового флоу (сначала привязка, потом
        # деньги), их ведёт poll_sbp_binding. Если реконсилер заберёт их себе,
        # он привяжет счёт, но списания не сделает — юзер останется без подписки.
        Subscription.status != "binding",
    ).all()

    for sub in subs:
        summary["checked"] += 1
        st = provider.get_account_qr_state(sub.sbp_request_key)  # type: ignore[attr-defined]
        status = (st or {}).get("status")
        token = (st or {}).get("account_token")
        bank = (st or {}).get("bank_member_id")

        if status == "ACTIVE" and token:
            # Сохраняем привязку через _upsert_payment_method (синтетический event).
            ev = WebhookEvent(
                payment_id=sub.yk_payment_id or "",
                event_type="payment.succeeded",
                payment_method="sbp",
                account_token=str(token),
                bank_member_id=str(bank) if bank else None,
                customer_key=str(sub.user_id),
            )
            pm = _upsert_payment_method(db, sub.user_id, ev)
            if pm:
                sub.payment_method_id = pm.id
            sub.sbp_request_key = None  # готово — больше не поллим
            if sub.yk_method != "sbp":
                sub.yk_method = "sbp"
            db.commit()
            summary["bound"] += 1
            log.info(
                "resolve_sbp_bindings: sub=%s привязка ACTIVE → pm=%s, автопродление включено",
                sub.id, pm.id if pm else None,
            )
        elif status in ("INACTIVE", "REJECTED") or (sub.created_at and sub.created_at < cutoff):
            # Новый RequestKey не дал привязки (перебито/таймаут). Частый кейс —
            # «вернувшийся уже-привязанный юзер»: банк не переспрашивает привязку,
            # новый ключ висит PROCESSING, ЗАТО прошлая привязка всё ещё ACTIVE
            # (токен становится INACTIVE только при ПОДТВЕРЖДЕНИИ новой привязки).
            # Поэтому переиспользуем последнюю живую ЗАРЯЖАЕМУЮ СБП-привязку юзера,
            # если есть. Money-safe: мёртвый токен лишь провалит ОДНО продление
            # (ChargeQr 3015/5031 → not nsf → без card-1 fallback) — как и сегодня;
            # зато в типичном кейсе автопродление сохраняется. Оптимистично, БЕЗ
            # повторной проверки ACTIVE: GetAddAccountQrState по СТАРОМУ RequestKey
            # может вернуть INACTIVE для ЗАПРОСА, хотя ТОКЕН ещё заряжается
            # (request-superseded ≠ token-dead) → проверка дала бы ложный отказ и
            # навсегда потеряла бы живую привязку. bank_member_id обязателен для
            # ChargeQr (иначе 5031) → отсекаем legacy-017 строки без него.
            # ⚠️ Линковка без row-lock корректна при ОДНОМ orchestrator-процессе
            # (15-мин слоты не пересекаются, см. run_expire_only); второй
            # параллельный процесс мог бы сдвоить — это деплой-инвариант, не гард.
            reuse_pm = db.query(UserPaymentMethod).filter(
                UserPaymentMethod.user_id == sub.user_id,
                UserPaymentMethod.method_type == "sbp",
                UserPaymentMethod.deleted_at.is_(None),
                UserPaymentMethod.account_token.isnot(None),
                UserPaymentMethod.bank_member_id.isnot(None),
            ).order_by(
                UserPaymentMethod.created_at.desc(), UserPaymentMethod.id.desc()
            ).first()
            sub.sbp_request_key = None  # больше не поллим (и не оставляем stale-ключ)
            if reuse_pm:
                sub.payment_method_id = reuse_pm.id
                if sub.yk_method != "sbp":
                    sub.yk_method = "sbp"
                db.commit()
                summary["reused"] += 1
                log.info(
                    "resolve_sbp_bindings: sub=%s новый ключ не привязался (status=%s) → "
                    "переиспользуем прошлую СБП-привязку pm=%s, автопродление сохранено",
                    sub.id, status, reuse_pm.id,
                )
            else:
                db.commit()
                summary["gave_up"] += 1
                log.info(
                    "resolve_sbp_bindings: sub=%s привязки нет (status=%s) → разовая подписка",
                    sub.id, status,
                )
        else:
            summary["pending"] += 1  # PROCESSING, ждём следующий цикл

    if summary["checked"]:
        log.info("resolve_sbp_bindings: %s", summary)
    return summary


# ═══════════════════════════════════════════════════════════════════════════════
#  8. Helpers для UI «Сохранённые карты»
# ═══════════════════════════════════════════════════════════════════════════════

def list_payment_methods(db: Session, user: User) -> list[UserPaymentMethod]:
    """Все активные (не удалённые) карты юзера, default первой."""
    return db.query(UserPaymentMethod).filter(
        UserPaymentMethod.user_id == user.id,
        UserPaymentMethod.deleted_at.is_(None),
    ).order_by(
        UserPaymentMethod.is_default.desc(),
        UserPaymentMethod.created_at.desc(),
    ).all()


def get_default_payment_method(db: Session, user: User) -> UserPaymentMethod | None:
    """Default карта или первая активная если default не отмечен."""
    pms = list_payment_methods(db, user)
    if not pms:
        return None
    return next((p for p in pms if p.is_default), pms[0])


def soft_delete_payment_method(
    db: Session, user: User, payment_method_id: int
) -> bool:
    """
    Отвязать способ оплаты: soft-delete строки + СТИРАНИЕ рекуррент-токенов.
    Возвращает True если удалено, False если не нашли.

    Токены (rebill_id / account_token) обнуляются, а не только скрываются:
    требование платёжных провайдеров (ЮKassa при подключении автоплатежей,
    T-Bank RemoveCustomer-compliance) — при самостоятельной отвязке юзером
    магазин обязан удалить токен повторных списаний из своей системы.
    Провайдеру ничего сообщать не нужно. Строка остаётся для аудита
    (card_last4/brand), но списать по ней уже нечем.
    """
    pm = db.query(UserPaymentMethod).filter(
        UserPaymentMethod.id == payment_method_id,
        UserPaymentMethod.user_id == user.id,
        UserPaymentMethod.deleted_at.is_(None),
    ).first()
    if not pm:
        return False

    pm.deleted_at = datetime.now(timezone.utc)
    pm.rebill_id = None
    pm.account_token = None
    was_default = pm.is_default
    pm.is_default = False
    db.flush()

    # Если удалили default — назначим default'ом следующую активную (если есть)
    if was_default:
        next_pm = db.query(UserPaymentMethod).filter(
            UserPaymentMethod.user_id == user.id,
            UserPaymentMethod.deleted_at.is_(None),
        ).order_by(UserPaymentMethod.created_at.desc()).first()
        if next_pm:
            next_pm.is_default = True
            db.flush()

    db.commit()
    log.info("Soft-deleted payment method id=%s user=%s", payment_method_id, user.id)
    return True
