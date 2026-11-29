"""
Квота алертов по тарифу — общая логика для API (resume) и eval-loop'а.

Квота (features.py telegram_alerts_quota): free=0, basic=20, pro/admin=∞.
Подписка кончилась → users.role откатывается в 'free' → квота 0. Раньше
активные алерты такого юзера продолжали срабатывать: подписки нет, а услуга
осталась (решение владельца 2026-11-29 — ставить такие алерты на паузу).

Модуль без FastAPI-зависимостей: его импортирует host-side signals/alerts_run.py.
"""
from __future__ import annotations

from typing import Iterable, Optional, Sequence

from api.billing.features import get_common_features

# Событие в alert_events, отличимое от ручной паузы ('paused') — для статистики
# «сколько алертов заморожено из-за окончания подписки». ≤16 символов (колонка).
PLAN_PAUSED_EVENT = "plan_paused"

NO_PLAN_DETAIL = "Уведомления доступны на тарифе Basic и Pro — продлите подписку, чтобы включить их снова"


def alerts_quota_for_role(role: Optional[str]) -> Optional[int]:
    """Лимит активных алертов для users.role. None — безлимит.

    'user' (legacy) и неизвестные роли → free (0); 'admin' → pro (∞).
    """
    return get_common_features((role or "free").lower()).get("telegram_alerts_quota", 0)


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
