"""Квота алертов по тарифу: кого ставить на паузу (api/services/alert_quota.py)."""
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from api.services.alert_quota import alerts_quota_for_role, over_quota, plan_pauses

T0 = datetime(2026, 6, 1, tzinfo=timezone.utc)


def _a(aid, uid, days):
    return SimpleNamespace(id=aid, user_id=uid, created_at=T0 + timedelta(days=days))


def test_quota_by_role():
    assert alerts_quota_for_role("free") == 0
    assert alerts_quota_for_role("user") == 0      # legacy → free
    assert alerts_quota_for_role(None) == 0
    assert alerts_quota_for_role("weird") == 0
    assert alerts_quota_for_role("basic") == 20
    assert alerts_quota_for_role("pro") is None
    assert alerts_quota_for_role("admin") is None
    assert alerts_quota_for_role("BASIC") == 20


def test_over_quota_keeps_oldest():
    items = [_a(3, 1, 3), _a(1, 1, 1), _a(2, 1, 2)]
    assert [a.id for a in over_quota(items, 2)] == [3]
    assert sorted(a.id for a in over_quota(items, 0)) == [1, 2, 3]
    assert over_quota(items, 3) == []
    assert over_quota(items, None) == []


def test_plan_pauses_expired_and_downgraded():
    alerts = [_a(1, 10, 1), _a(2, 10, 2),                          # free (подписка кончилась)
              *[_a(100 + i, 20, i) for i in range(22)],            # basic, 22 активных
              *[_a(200 + i, 30, i) for i in range(50)],            # pro
              _a(300, 40, 1),                                      # admin
              _a(400, 50, 1)]                                      # юзер удалён (нет роли)
    roles = {10: "free", 20: "basic", 30: "pro", 40: "admin"}
    ids = sorted(a.id for a in plan_pauses(alerts, roles))
    assert ids == [1, 2, 120, 121]
