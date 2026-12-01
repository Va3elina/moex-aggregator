"""
Квота алертов по тарифу и задержка данных для бесплатных — общая логика для API
(создание / включение) и eval-loop'а (signals/alerts_run.py).

Схема (решение владельца 2026-12-01): тариф ограничивает только число АКТИВНЫХ
уведомлений одновременно — free (с аккаунтом) 2, Basic 20, Pro 100, админ без
ограничений (features.py telegram_alerts_quota). Уведомления на паузе и
сработавшие разовые в лимит не входят.

Подписка кончилась → users.role откатывается в 'free' → лишние активные
уведомления eval-loop ставит на паузу (оставляет самые старые в пределах
лимита free).

Бесплатный тариф видит открытые позиции с задержкой в день (features.py
open_interest.data_delay_hours) — значит, и его уведомления по позициям
считаются по вчерашним данным и только по дневной публикации: иначе
уведомление выдавало бы ту свежесть, за которую платят на Basic.

Модуль без FastAPI-зависимостей: его импортирует host-side signals/alerts_run.py.
"""
from __future__ import annotations

from datetime import date, timedelta
from typing import Iterable, Optional, Sequence

from api.billing.features import get_common_features, get_indicator_limits

# Событие в alert_events, отличимое от ручной паузы ('paused') — для статистики
# «сколько алертов заморожено из-за окончания подписки». ≤16 символов (колонка).
PLAN_PAUSED_EVENT = "plan_paused"

NO_PLAN_DETAIL = "Уведомления доступны после регистрации — войдите в аккаунт"

# Индикаторы на данных открытых позиций — для них действует задержка тарифа.
OI_ALERT_INDICATORS = ("oi_zscore", "oi_move", "oi_participants", "oi_level", "oi_extreme")


def _role(role: Optional[str]) -> str:
    return (role or "free").lower()


def alerts_quota_for_role(role: Optional[str]) -> Optional[int]:
    """Лимит АКТИВНЫХ уведомлений для users.role. None — без ограничений (админ).

    'user' (legacy) и неизвестные роли → free.
    """
    r = _role(role)
    if r == "admin":
        return None
    return get_common_features(r).get("telegram_alerts_quota", 0)


def quota_error(role: Optional[str], active_now: int, adding: int = 1) -> Optional[str]:
    """Текст отказа, если `adding` новых активных уведомлений не помещаются в лимит.
    None — помещаются."""
    quota = alerts_quota_for_role(role)
    if quota is None:
        return None
    if quota == 0:
        return NO_PLAN_DETAIL
    if active_now + adding > quota:
        nxt = {"free": " — перейдите на Basic, там 20", "basic": " — перейдите на Pro, там 100"}.get(_role(role), "")
        return (f"На вашем тарифе можно держать включёнными {quota} уведомлений одновременно. "
                f"Поставьте ненужные на паузу или удалите их{nxt}")
    return None


def oi_as_of_for_role(role: Optional[str], today: Optional[date] = None) -> Optional[date]:
    """Последняя дата данных открытых позиций, которую видит тариф. None — без задержки.

    Совпадает с сайтом (access_control.get_effective_end_date): free — вчера."""
    r = _role(role)
    if r == "admin":
        return None
    delay_h = get_indicator_limits(r, "open_interest").get("data_delay_hours", 0) or 0
    if not delay_h:
        return None
    days_back = max(1, delay_h // 24)
    return (today or date.today()) - timedelta(days=days_back)


def intraday_allowed_for_role(role: Optional[str]) -> bool:
    """Ранние срабатывания по 5 мин / 1 часу — только тарифам без задержки данных."""
    return oi_as_of_for_role(role) is None


def tier_feature_error(role: Optional[str], indicator: str, metric: Optional[str],
                       clgroup: Optional[str]) -> Optional[str]:
    """Уведомление по тому, чего тариф не видит на графике, — текст отказа.

    Free не видит срез «Юрлица» и показатель «Число трейдеров» (features.py
    open_interest.clgroup_yur / metric_traders) — уведомления по ним тоже нельзя."""
    if indicator not in OI_ALERT_INDICATORS or _role(role) == "admin":
        return None
    limits = get_indicator_limits(_role(role), "open_interest")
    if (clgroup or "").upper() == "YUR" and not limits.get("clgroup_yur", True):
        return "Уведомления по юрлицам доступны на тарифе Basic и Pro"
    if (indicator == "oi_participants" or metric == "npart") and not limits.get("metric_traders", True):
        return "Уведомления по числу трейдеров доступны на тарифе Basic и Pro"
    return None


def over_quota(active: Sequence, quota: Optional[int]) -> list:
    """Какие из АКТИВНЫХ алертов одного юзера сверх квоты — их ставим на паузу.

    Оставляем самые старые (их юзер ставил первыми, пока платил), паузим самые
    новые. `active` — объекты с .id и .created_at.
    """
    if quota is None or len(active) <= quota:
        return []
    ordered = sorted(active, key=lambda a: (a.created_at is None, a.created_at, a.id))
    return ordered[quota:]


def plan_pauses(alerts: Iterable, roles: dict) -> list:
    """По всем активным алертам → список тех, что надо поставить на паузу.

    `roles` — {user_id: users.role}. Юзер без строки в roles (удалён) не трогается:
    eval-loop его и так пропускает.
    """
    by_user: dict = {}
    for a in alerts:
        by_user.setdefault(a.user_id, []).append(a)
    out: list = []
    for uid, items in by_user.items():
        if uid not in roles:
            continue
        out.extend(over_quota(items, alerts_quota_for_role(roles[uid])))
    return out
