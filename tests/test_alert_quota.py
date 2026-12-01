"""Лимиты уведомлений по тарифу и задержка данных для бесплатных
(api/services/alert_quota.py)."""
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

from api.services.alert_quota import (
    alerts_quota_for_role, intraday_allowed_for_role, oi_as_of_for_role,
    over_quota, plan_pauses, quota_error,
)

T0 = datetime(2026, 6, 1, tzinfo=timezone.utc)


def _a(aid, uid, days):
    return SimpleNamespace(id=aid, user_id=uid, created_at=T0 + timedelta(days=days))


def test_quota_by_role():
    assert alerts_quota_for_role("free") == 2
    assert alerts_quota_for_role("user") == 2      # legacy → free
    assert alerts_quota_for_role(None) == 2
    assert alerts_quota_for_role("weird") == 2
    assert alerts_quota_for_role("basic") == 20
    assert alerts_quota_for_role("BASIC") == 20
    assert alerts_quota_for_role("pro") == 100
    assert alerts_quota_for_role("admin") is None  # админ — без ограничений


def test_quota_error():
    assert quota_error("free", 0) is None
    assert quota_error("free", 1) is None
    assert "2 уведомлений" in quota_error("free", 2)
    assert "Basic" in quota_error("free", 2)
    assert quota_error("basic", 19) is None
    assert "Pro" in quota_error("basic", 20)
    assert quota_error("basic", 15, adding=5) is None
    assert quota_error("basic", 15, adding=6) is not None
    assert quota_error("pro", 99) is None
    assert quota_error("pro", 100) is not None
    assert quota_error("admin", 10_000) is None


def test_free_sees_oi_with_one_day_delay():
    today = date(2026, 12, 1)
    assert oi_as_of_for_role("free", today) == date(2026, 11, 30)
    assert oi_as_of_for_role("user", today) == date(2026, 11, 30)
    assert oi_as_of_for_role("basic", today) is None
    assert oi_as_of_for_role("pro", today) is None
    assert oi_as_of_for_role("admin", today) is None
    assert intraday_allowed_for_role("free") is False
    assert intraday_allowed_for_role("basic") is True


def test_over_quota_keeps_oldest():
    items = [_a(3, 1, 3), _a(1, 1, 1), _a(2, 1, 2)]
    assert [a.id for a in over_quota(items, 2)] == [3]
    assert sorted(a.id for a in over_quota(items, 0)) == [1, 2, 3]
    assert over_quota(items, 3) == []
    assert over_quota(items, None) == []


def test_plan_pauses_by_tier():
    alerts = [_a(1, 10, 1), _a(2, 10, 2), _a(3, 10, 3),          # free: 3 активных → 1 лишнее
              *[_a(100 + i, 20, i) for i in range(22)],          # basic: 22 → 2 лишних
              *[_a(200 + i, 30, i) for i in range(101)],         # pro: 101 → 1 лишнее
              *[_a(400 + i, 40, i) for i in range(150)],         # admin: без ограничений
              _a(900, 50, 1)]                                    # юзер удалён (нет роли)
    roles = {10: "free", 20: "basic", 30: "pro", 40: "admin"}
    ids = sorted(a.id for a in plan_pauses(alerts, roles))
    assert ids == [3, 120, 121, 300]


def test_free_cannot_alert_on_paid_views():
    from api.services.alert_quota import tier_feature_error
    assert tier_feature_error("free", "oi_level", "net", "FIZ") is None
    assert "юрлиц" in tier_feature_error("free", "oi_level", "net", "YUR")
    assert "трейдер" in tier_feature_error("free", "oi_level", "npart", "FIZ")
    assert "трейдер" in tier_feature_error("free", "oi_participants", "atr", "FIZ")
    assert tier_feature_error("basic", "oi_level", "npart", "YUR") is None
    assert tier_feature_error("admin", "oi_level", "npart", "YUR") is None
    assert tier_feature_error("free", "strength_level", "200", None) is None
