"""Алерт «клиент не смог оплатить» (api/billing/admin_notify.py: watch_checkouts).

Что проверяем:
  - форма, на которой клиент дошёл до 3DS / получил отказ, после смерти даёт
    одно событие checkout_failed; просто открытая и брошенная — нет;
  - стадия запоминается, пока форма жива: после истечения банк отдаёт только
    DEADLINE_EXPIRED;
  - сообщение сводит попытки клиента за сутки и не повторяется чаще окна;
  - первое списание по СБП показывает код банка из журнала вебхуков.
"""
import os

os.environ.setdefault("DB_URL", "sqlite:///unused-test.db")

from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import text

from api.billing import admin_notify, webhook_log

NOW = datetime.now(timezone.utc).replace(microsecond=0)
KIND = admin_notify.KIND_CHECKOUT_FAILED

_EVENTS_DDL = """
CREATE TABLE billing_events (
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    kind              TEXT NOT NULL,
    user_id           INTEGER,
    subscription_id   INTEGER,
    payment_method_id INTEGER,
    old_status        TEXT,
    new_status        TEXT,
    amount            NUMERIC(10, 2),
    created_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    notified_at       TIMESTAMP,
    skipped           BOOLEAN NOT NULL DEFAULT 0
)
"""
_WATCH_DDL = """
CREATE TABLE checkout_watch (
    subscription_id  INTEGER PRIMARY KEY,
    last_status      VARCHAR(32),
    peak_status      VARCHAR(32),
    error_code       VARCHAR(16),
    checks           INTEGER NOT NULL DEFAULT 0,
    first_checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    checked_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    closed           BOOLEAN NOT NULL DEFAULT 0
)
"""


@pytest.fixture()
def db():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from api.models.payment_method import UserPaymentMethod
    from api.models.subscription import Subscription
    from api.models.user import User

    engine = create_engine("sqlite:///:memory:")
    for model in (User, UserPaymentMethod, Subscription):
        model.__table__.create(engine)
    s = sessionmaker(bind=engine)()
    s.execute(text(_EVENTS_DDL))
    s.execute(text("CREATE UNIQUE INDEX ev_cf_uq ON billing_events (subscription_id) "
                   "WHERE kind = 'checkout_failed'"))
    s.execute(text(_WATCH_DDL))
    s.add(User(id=1, email="u@example.com", hashed_password="x", role="basic", is_verified=True))
    s.add(UserPaymentMethod(id=10, user_id=1, provider="tbank", method_type="sbp", account_token="t"))
    s.commit()
    yield s
    s.close()


def _form(db, pid, min_ago=10, status="pending", pm=None):
    from api.models.subscription import Subscription
    r = Subscription(
        user_id=1, tier="pro", period="yearly", plan_id="pro_yearly", amount=38940,
        status=status, yk_payment_id=pid, payment_method_id=pm,
        created_at=NOW - timedelta(minutes=min_ago),
    )
    db.add(r)
    db.commit()
    return r


class Bank:
    """Фальшивый GetState: статус по PaymentId, меняется между проходами."""
    def __init__(self, **st):
        self.st = st

    def __call__(self, sub):
        s = self.st.get(sub.yk_payment_id)
        return None if s is None else {"Status": s[0], "ErrorCode": s[1] if len(s) > 1 else "0"}


def _events(db):
    return db.execute(text("SELECT kind, subscription_id FROM billing_events ORDER BY id")).all()


def test_3ds_stuck_form_flagged_once_after_it_dies(db):
    sub = _form(db, "p1")
    bank = Bank(p1=("3DS_CHECKING",))
    assert admin_notify.watch_checkouts(db, now=NOW, verify=bank) == {"checked": 1, "flagged": 0}
    bank.st["p1"] = ("DEADLINE_EXPIRED",)          # после истечения банк про 3DS забыл
    assert admin_notify.watch_checkouts(db, now=NOW + timedelta(minutes=60), verify=bank)["flagged"] == 1
    assert _events(db) == [(KIND, sub.id)]
    # Форма закрыта — больше банк про неё не спрашиваем и не дублируем.
    assert admin_notify.watch_checkouts(db, now=NOW + timedelta(minutes=75), verify=bank) == {"checked": 0, "flagged": 0}
    assert db.get(type(sub), sub.id).status == "pending"   # статус подписки не трогаем


def test_abandoned_form_is_not_flagged(db):
    _form(db, "p1")
    bank = Bank(p1=("FORM_SHOWED",))
    admin_notify.watch_checkouts(db, now=NOW, verify=bank)
    bank.st["p1"] = ("DEADLINE_EXPIRED",)
    assert admin_notify.watch_checkouts(db, now=NOW + timedelta(minutes=60), verify=bank)["flagged"] == 0
    assert _events(db) == []


def test_rejected_on_form_is_flagged_with_code(db):
    sub = _form(db, "p1")
    admin_notify.watch_checkouts(db, now=NOW, verify=Bank(p1=("REJECTED", "1051")))
    assert _events(db) == [(KIND, sub.id)]
    msg = admin_notify._render_event(db, {
        "kind": KIND, "user_id": 1, "subscription_id": sub.id, "payment_method_id": None,
        "old_status": "pending", "new_status": "rejected", "amount": 38940, "created_at": NOW})
    assert "Клиент не смог оплатить" in msg and "банк отклонил (код 1051)" in msg


@pytest.mark.parametrize("kw", [
    {"min_ago": admin_notify.CHECKOUT_WATCH_HOURS * 60 + 5},   # старая форма
    {"status": "active"},
    {"pm": 10},                                                # автосписание, у него свой алерт
])
def test_not_watched(db, kw):
    _form(db, "p1", **kw)
    assert admin_notify.watch_checkouts(db, now=NOW, verify=Bank(p1=("REJECTED",)))["checked"] == 0


def test_message_summarises_attempts_and_is_quiet_after(db):
    a = _form(db, "p1", min_ago=120)
    b = _form(db, "p2", min_ago=90)
    c = _form(db, "p3", min_ago=80)
    bank = Bank(p1=("3DS_CHECKING",), p2=("FORM_SHOWED",), p3=("3DS_CHECKING",))
    admin_notify.watch_checkouts(db, now=NOW - timedelta(minutes=30), verify=bank)
    bank.st = {k: ("DEADLINE_EXPIRED",) for k in ("p1", "p2", "p3")}
    assert admin_notify.watch_checkouts(db, now=NOW, verify=bank)["flagged"] == 2   # a и c, не b

    # Как dispatch_pending (FOR UPDATE в sqlite нет): рендер, отправка, отметка.
    sent = []
    for ev in db.execute(text("SELECT * FROM billing_events ORDER BY id")).mappings().all():
        msg = admin_notify._render_event(db, dict(ev, created_at=NOW))
        if msg:
            sent.append(msg)
            db.execute(text("UPDATE billing_events SET notified_at = :t WHERE id = :id"),
                       {"t": datetime.now(timezone.utc), "id": ev["id"]})
    assert len(sent) == 1                                       # второе событие гасит окно тишины
    msg = sent[0]
    assert "u@example.com" in msg and "Попытки за сутки, МСК (3)" in msg
    assert msg.count("застрял на подтверждении 3DS") == 2
    assert "открыл форму, не оплатил" in msg
    assert "Денег не списано" in msg


def test_no_message_if_client_paid_later(db):
    sub = _form(db, "p1", min_ago=90)
    _form(db, "p2", min_ago=5, status="active")
    ev = {"kind": KIND, "user_id": 1, "subscription_id": sub.id, "payment_method_id": None,
          "old_status": "pending", "new_status": "deadline_expired", "amount": 1, "created_at": NOW}
    assert admin_notify._render_event(db, ev) is None


def test_first_sbp_charge_shows_bank_code(db):
    sub = _form(db, "p9", status="failed", pm=10)
    webhook_log.bank_webhook_log.create(db.connection())
    db.execute(webhook_log.bank_webhook_log.insert().values(
        payment_id="p9", status="REJECTED", error_code="5063", has_rebill_id=False,
        has_account_token=False, result="no_subscription"))
    db.commit()
    msg = admin_notify._render_event(db, {
        "kind": "payment_failed", "user_id": 1, "subscription_id": sub.id, "payment_method_id": 10,
        "old_status": "pending", "new_status": "failed", "amount": 38940, "created_at": NOW})
    assert "Первое списание не прошло" in msg and "Код банка: 5063" in msg
