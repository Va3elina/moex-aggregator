#!/usr/bin/env python3
"""Юнит-тесты рекордных потоков «Денег в фондах» (signals/funds_flow_notify.py) и общего расчёта графика
(api/services/fund_flows.py). Чистая логика без БД.

Запуск:
    pytest tests/test_funds_flow_notify.py
"""
import os
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
os.environ.setdefault("DB_URL", "postgresql+pg8000://ci:ci@127.0.0.1:1/ci")

from api.services import fund_flows as ff  # noqa: E402
from signals import funds_flow_notify as fn  # noqa: E402

CATS = {
    "bonds": {"name": "Облигации", "index": "RGBITR", "funds": {
        1: {"ticker": "A", "name": "A", "subcategory": "Длинные", "uk_id": "5"},
        2: {"ticker": "B", "name": "B", "subcategory": "Длинные", "uk_id": "5"},
        3: {"ticker": "C", "name": "C", "subcategory": "Короткие", "uk_id": "7"},
    }},
    "stocks": {"name": "Акции", "index": "IMOEX", "funds": {
        4: {"ticker": "D", "name": "D", "subcategory": "Управляемые фонды акций", "uk_id": "5"},
        5: {"ticker": "E", "name": "E", "subcategory": None, "uk_id": "5"},
    }},
}


def _bars(flows, start=date(2024, 1, 1), step=1):
    return [{"period_end": (start + timedelta(days=i * step)).isoformat(), "flow": f} for i, f in enumerate(flows)]


def test_fill_series_mirrors_router_sql():
    raw = [
        (1, date(2023, 12, 29), 100.0, 10.0),      # до date_from: протягивается на первую дату сетки
        (1, date(2024, 1, 3), None, None),
        (1, date(2024, 1, 5), 110.0, 10.5),
        (2, date(2024, 1, 2), 50.0, 1.0),
        (2, date(2024, 1, 4), 55.0, None),
    ]
    s = ff.fill_series(raw, [1, 2], date(2024, 1, 1))
    assert [d.day for d, _, _ in s[1]] == [2, 3, 4, 5]
    assert s[1][0] == (date(2024, 1, 2), 100.0, 10.0)
    assert s[1][1] == (date(2024, 1, 3), 100.0, 10.0)        # пустая строка → последнее непустое
    assert s[2][-1] == (date(2024, 1, 5), 55.0, 1.0)         # pay протянут отдельно от nav
    only2 = ff.fill_series(raw, [2], date(2024, 1, 1))
    assert [d.day for d, _, _ in only2[2]] == [2, 4]          # сетка — только даты выбранных фондов


def test_daily_flow_removes_revaluation():
    series = {1: [(date(2024, 1, 1), 100.0, 10.0), (date(2024, 1, 2), 120.0, 11.0)]}
    rows = ff.daily_rows(series, {})
    assert len(rows) == 1
    assert abs(rows[0][2] - 10.0) < 1e-9                       # +20 СЧА, из них +10 — рост пая


def test_weekly_slots_and_partial_last_week():
    d0 = date(2024, 1, 1)                                     # понедельник
    series = {1: [(d0 + timedelta(days=i), 1e9 * (1 + i), 1.0) for i in range(10)]}
    bars = ff.slot_flows(series, {}, "1w")
    assert len(bars) == 1                                     # первый слот без предыдущего не рисуется
    assert bars[0]["period_end"] == "2024-01-10" and bars[0]["flow"] == 3.0


def test_corrections_subtract_reorg_jump():
    cat = {7: {"ticker": "SBGD"}}
    series = {7: [(date(2024, 9, 2), 10e9, 1.0), (date(2024, 9, 3), 8.5e9, 1.0), (date(2024, 9, 4), 8.5e9, 1.0)]}
    corr = ff.corrections("gold", cat, series)
    assert corr == {(7, date(2024, 9, 3)): -1.5e9}
    assert abs(ff.daily_rows(series, corr)[0][2]) < 1e-6      # ликвидация части фонда — не отток


def test_slices_as_on_page():
    names = [s["name"] for s in fn.slices(CATS)]
    assert names == ["Облигации · все фонды", "Облигации · Длинные", "Облигации · Короткие",
                     "Акции · все фонды", "Акции · Управляемые фонды"]
    assert fn.slices(CATS)[1]["ids"] == [1, 2]


def test_bar_records_windows_and_sides():
    hist = [0.5] * 2000                                        # история от 5 лет — «за всё время»
    assert fn.bar_records(_bars(hist + [1.0])) == [("in", "за всё время")]
    assert fn.bar_records(_bars(hist + [-1.0])) == [("out", "за всё время")]
    # выше всей истории, но истории ~1,1 года — рекорд по её длине, не «за всё время» (Вадим 18.11)
    assert fn.bar_records(_bars([0.5] * 400 + [1.0])) == [("in", "за год")]
    assert fn.bar_records(_bars([0.5] * 800 + [1.0])) == [("in", "за 2 года")]
    # приток больше, чем 200 дней назад, но не больше, чем 300 дней назад → рекорд за полгода
    flows = [0.1] * 400
    flows[100] = 2.0
    flows[200] = 1.5
    assert fn.bar_records(_bars(flows + [1.8])) == [("in", "за полгода")]
    assert fn.bar_records(_bars([0.1] * 100 + [5.0])) == []    # меньше года истории
    assert fn.bar_records(_bars(hist + [0.5])) == []           # повтор максимума — не рекорд


def test_slot_coverage_week_3_of_5_month_60pct():
    def series(days):
        return {1: [(d, 1.0, 1.0) for d in days]}
    mon = date(2026, 11, 2)
    week = [mon + timedelta(days=i) for i in range(5)]
    assert not fn.slot_covered(series(week[:1]), "1w", week[0])     # 2 ноября: один день — не неделя
    assert not fn.slot_covered(series(week[:2]), "1w", week[1])
    assert fn.slot_covered(series(week[:3]), "1w", week[2])
    assert fn.slot_covered(series(week[:1]), "1d", week[0])
    # ноябрь 2026: 21 рабочий день → нужно 13
    nov = [d for d in (date(2026, 11, 1) + timedelta(days=i) for i in range(30)) if d.weekday() < 5]
    assert len(nov) == 21
    assert not fn.slot_covered(series(nov[:12]), "1m", nov[11])
    assert fn.slot_covered(series(nov[:13]), "1m", nov[12])
    # прошлые слоты на счёт не влияют
    assert not fn.slot_covered(series([date(2026, 10, 30)] * 1 + nov[:1]), "1m", nov[0])
    # общее правило для всех уведомлений: по числу дней с данными
    assert not ff.slot_covered(2, "1w", date(2026, 11, 3)) and ff.slot_covered(3, "1w", date(2026, 11, 4))
    assert not ff.slot_covered(12, "1m", date(2026, 11, 17)) and ff.slot_covered(13, "1m", date(2026, 11, 18))
    assert ff.slot_covered(1, "1d", date(2026, 11, 2))


def test_senior_horizon_only_one_message():
    base = {"cat": "bonds", "sub": "Длинные", "window": "за год", "day": date(2026, 11, 5)}
    d, w, m = ({**base, "side": "in", "tf": tf} for tf in ("1d", "1w", "1m"))
    other = {**base, "side": "out", "tf": "1w"}
    got = fn.senior_only([d, w, m, other])
    assert got == [m, other]                                  # приток — один месяц; отток — своё сообщение
    assert m["folded"] == [d, w] and "folded" not in other
    assert fn.senior_only([{**base, "side": "in", "tf": "1d"}, {**base, "side": "in", "tf": "1w"}])[0]["tf"] == "1w"


def test_mark_three_tiers():
    from signals import signal_marks as sm
    for w in ("за 3 месяца", "за полгода", "за год"):
        assert fn.mark(w) == "" and sm.silent(w)               # для понимания: без значка и без звука
    for w in ("за 2 года", "за 3 года", "за 5 лет"):
        assert fn.mark(w) == sm.PULSE + " " and not sm.silent(w)
    assert fn.mark("за всё время") == sm.FIRE + " " and not sm.silent("за всё время")
    assert ">🔥</tg-emoji>" in sm.FIRE and ">🟠</tg-emoji>" in sm.PULSE   # запасной — эмодзи, иначе ENTITY_TEXT_INVALID


def test_message_and_link():
    x = {**fn.slices(CATS)[1], "tf": "1w", "side": "out", "window": "за 2 года", "day": date(2026, 10, 24),
         "flow": -5.33, "prev_day": "2024-08-30", "prev_flow": -6.1}
    msg = fn.message(x)
    assert msg == (fn.signal_marks.PULSE + " <b>Облигации · Длинные</b>\nОтток за неделю — рекорд за 2 года\n"
                   "−5,3 млрд ₽ за неделю · сильнее было 30 авг 2024: −6,1 млрд ₽")
    bars = [{"period_end": "2020-12-20", "flow": -4.3}, {"period_end": "2021-01-01", "flow": 1.0}, {"period_end": "2026-10-24", "flow": -5.33}]
    m = fn.message({**x, "window": "за всё время", "_bars": bars})
    assert "прежний рекорд −4,3 млрд ₽, 20 дек 2020" in m
    # ссылка — кнопкой «Открыть график» под сообщением (signals/framesignal._markup)
    assert "/funds-money?category=bonds&funds=1,2&tf=1w&period=3y" in fn.chart_url(x)
    # цифры потока в сообщении есть с 18.11 (макет уведомлений; прежнее правило 13.10 «цифры не нужны» снято)


def test_one_message_per_bar():
    x = {"cat": "bonds", "sub": "Длинные", "side": "in", "tf": "1d", "window": "за полгода", "day": date(2026, 12, 9)}
    assert fn._key(x) == "bonds|Длинные|in|1d"
    prev = {"day": "2026-12-09", "rank": fn.RANK["за полгода"]}
    assert fn.due(x, None)
    assert not fn.due(x, prev)                                 # тот же день — уже писали
    assert not fn.due({**x, "window": "за 3 месяца"}, prev)
    assert fn.due({**x, "window": "за год"}, prev)             # окно длиннее — сразу
    assert fn.due({**x, "day": date(2026, 12, 10)}, prev)      # новый день — без паузы 30 дней
    assert not fn.due({**x, "day": date(2026, 12, 8)}, prev)   # данные откатились на день назад — не повторяем
    # 09.12.2026 — среда: до конца недели молчим, в понедельник — новая неделя
    w = {**x, "tf": "1w"}
    assert not fn.due({**w, "day": date(2026, 12, 11)}, prev)
    assert fn.due({**w, "day": date(2026, 12, 11), "window": "за 3 года"}, prev)
    assert fn.due({**w, "day": date(2026, 12, 16)}, prev)
    m = {**x, "tf": "1m"}
    assert not fn.due({**m, "day": date(2026, 12, 31)}, prev)
    assert fn.due({**m, "day": date(2027, 1, 25)}, prev)
    # неделя через Новый год — одна и та же
    ny = {"day": "2026-12-30", "rank": fn.RANK["за полгода"]}
    assert not fn.due({**w, "day": date(2027, 1, 1)}, ny)
    assert fn.due({**w, "day": date(2027, 1, 6)}, ny)


def test_daily_record_line_in_senior_message():
    base = {**fn.slices(CATS)[0], "side": "in", "window": "за 3 года", "day": date(2026, 12, 9)}
    d, w = {**base, "tf": "1d", "flow": 40.148}, {**base, "tf": "1w", "flow": 75.9}
    top, = fn.senior_only([d, w])
    msg = fn.message(top)
    assert "Приток за неделю — рекорд за 3 года\n" in msg
    assert msg.endswith("\nв том числе за день +40,1 млрд ₽ — рекорд за 3 года")
    # свёрнута только неделя — строки о дне нет; одиночное сообщение — тоже
    m = {**base, "tf": "1m", "flow": 240.6}
    assert "в том числе" not in fn.message(fn.senior_only([{**base, "tf": "1w", "flow": 75.9}, m])[0])
    assert "в том числе" not in fn.message({**base, "tf": "1d", "flow": 40.148})


def test_logo_emoji():
    from signals import signal_marks as sm
    sm.LOGOS["oi:TEST"] = "123"
    try:
        assert sm.logo("oi:TEST") == '<tg-emoji emoji-id="123">▫️</tg-emoji> '
        assert sm.logo("oi:нет-такого") == ""                   # нет логотипа — без значка
    finally:
        del sm.LOGOS["oi:TEST"]
