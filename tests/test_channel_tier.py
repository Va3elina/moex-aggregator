#!/usr/bin/env python3
"""Тариф «Канал» и доступ в закрытый Telegram-канал (docs/tg-pay-bot.md, этап 6). Без БД.

Запуск:
    pytest tests/test_channel_tier.py
"""
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).parent.parent))
os.environ.setdefault("DB_URL", "postgresql+pg8000://ci:ci@127.0.0.1:1/ci")

from api.billing import plans  # noqa: E402
from signals import pay_bot as pb  # noqa: E402


def test_channel_prices():
    assert plans.PLANS["channel_monthly"].amount == 1900
    assert plans.PLANS["channel_yearly"].amount == 17880
    assert round(17880 / 12) == 1490
    assert plans.PLANS["channel_yearly"].badge == "Скидка 22%"


def test_channel_between_free_and_basic():
    lv = plans.TIER_LEVELS
    assert lv["free"] < lv["channel"] < lv["basic"] < lv["pro"]


def test_channel_hidden_from_pricing_until_on_sale(monkeypatch):
    monkeypatch.setattr(plans, "CHANNEL_ON_SALE", False)
    assert [t["tier"] for t in plans.tiers_grouped()] == ["free", "basic", "pro"]
    monkeypatch.setattr(plans, "CHANNEL_ON_SALE", True)
    assert [t["tier"] for t in plans.tiers_grouped()] == ["free", "channel", "basic", "pro"]


def test_channel_not_purchasable_until_on_sale(monkeypatch):
    import pytest
    from api.billing import service

    monkeypatch.setattr(service, "CHANNEL_ON_SALE", False)
    user = SimpleNamespace(id=1, role="free", is_verified=True, email="a@b.ru")
    with pytest.raises(ValueError, match="недоступен"):
        service.assert_can_purchase(None, user, plans.PLANS["channel_monthly"])


def test_access_tiers():
    assert set(plans.CHANNEL_ACCESS_TIERS) == {"channel", "basic", "pro"}
    assert "channel" not in plans.SITE_TIERS


def test_channel_only_user_stays_free_on_site():
    """sync_user_role: подписка «Канал» не открывает сайт."""
    from api.billing import service

    sub = SimpleNamespace(tier="channel")
    user = SimpleNamespace(id=1, role="free")

    class Q:
        def filter(self, *a):
            return self

        def all(self):
            return [sub]

    db = SimpleNamespace(query=lambda *a: Q(), flush=lambda: None)
    assert service.sync_user_role(db, user) == "free"
    sub.tier = "basic"
    assert service.sync_user_role(db, user) == "basic"


def test_link_token_parsing():
    tok = "A" * 32
    assert pb.link_token(f"link_{tok}") == tok
    assert pb.link_token("p1812") is None
    assert pb.link_token("link_short") is None
    assert pb.link_token(None) is None
    # длина /start-параметра у Telegram до 64: link_ + 32 символа токена влезает
    assert pb.clean_start_param(f"link_{tok}") == f"link_{tok}"


def test_channel_button_and_paid_text():
    assert pb.channel_button(None) == []
    assert pb.channel_button("https://t.me/+x")[0][0]["url"] == "https://t.me/+x"
    exp = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
    msg = pb.paid_text("channel", "monthly", exp, first=True)
    assert "Канал" in msg and "закрытый канал" in msg
    assert "framedata.ru" in pb.paid_text("basic", "monthly", exp, first=True)
