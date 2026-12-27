"""The ledger's forecast, pace, fall, credit-split and trend rules (issue 980).

Each test pins a condition in ``costs.ledger.lines`` that a mutation could set to true or false
without failing any other test of the ledger: a credit that is used up or has ended must not keep
lowering the forecast, and an unknown day must never become a zero.
"""

from __future__ import annotations

from datetime import date

import pytest

from nousergon_lib.costs.ledger import config as cfg
from nousergon_lib.costs.ledger.lines import (
    Line,
    credit_split,
    fell_from,
    line_forecast,
    recent_pace,
    trend_daily,
    trend_line,
)

MARCH = date(2026, 3, 1)


def credit(
    amount: float,
    start: date = MARCH,
    end: date | None = date(2026, 3, 31),
    remaining: float | None = None,
) -> cfg.CreditSpec:
    return cfg.CreditSpec(amount_usd=amount, start=start, end=end, remaining_usd=remaining)


# ----------------------------------------------------------------------------- credit split


def test_a_line_without_credits_has_zero_credit_and_keeps_the_forecast() -> None:
    for daily, mtd in (({date(2026, 3, 1): 1.0}, 1.0), ({date(2026, 3, 1): 1.0}, None), ({}, 5.0)):
        split = credit_split(daily, cfg.LineSpec(), MARCH, forecast=12.0, mtd=mtd)
        assert split.credit_usd == 0.0 and split.paid_forecast_usd == 12.0


def test_a_line_with_no_day_read_is_unknown_with_spend_and_zero_without() -> None:
    spec = cfg.LineSpec(credits=[credit(10.0)])
    with_spend = credit_split({}, spec, MARCH, forecast=12.0, mtd=5.0)
    assert with_spend.credit_usd is None and with_spend.paid_forecast_usd is None
    for mtd in (0.0, None):
        split = credit_split({}, spec, MARCH, forecast=12.0, mtd=mtd)
        assert split.credit_usd == 0.0 and split.paid_forecast_usd == 12.0


def test_a_used_up_credit_pays_nothing_more() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 6)}
    spec = cfg.LineSpec(credits=[credit(3.0)])
    split = credit_split(daily, spec, MARCH, forecast=31.0, mtd=5.0)
    assert split.credit_usd == 3.0
    assert split.paid_forecast_usd == 28.0


def test_a_credit_that_ended_by_the_newest_day_pays_nothing_further() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    ended_before = cfg.LineSpec(credits=[credit(100.0, start=MARCH, end=date(2026, 3, 5))])
    split = credit_split(daily, ended_before, MARCH, forecast=100.0, mtd=10.0)
    assert split.credit_usd == 5.0
    assert split.paid_forecast_usd == 95.0
    ended_on = cfg.LineSpec(credits=[credit(100.0, start=MARCH, end=date(2026, 3, 10))])
    split = credit_split(daily, ended_on, MARCH, forecast=100.0, mtd=10.0)
    assert split.credit_usd == 10.0
    assert split.paid_forecast_usd == 90.0


def test_a_credit_that_ends_midway_pays_its_share_of_the_days_left() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    spec = cfg.LineSpec(credits=[credit(100.0, start=MARCH, end=date(2026, 3, 20))])
    split = credit_split(daily, spec, MARCH, forecast=100.0, mtd=10.0)
    assert split.credit_usd == 10.0
    # 90 left covers 10 of the 21 days still to come: 90 * 10 / 21.
    assert split.paid_forecast_usd == pytest.approx(round(100.0 - 10.0 - 90.0 * 10 / 21, 2))


def test_no_future_credit_is_counted_on_the_last_day_of_the_month() -> None:
    daily = {date(2026, 3, 30): 5.0, date(2026, 3, 31): 10.0}
    spec = cfg.LineSpec(credits=[credit(100.0, start=date(2026, 3, 30), end=date(2026, 4, 30))])
    split = credit_split(daily, spec, MARCH, forecast=20.0, mtd=15.0)
    assert split.credit_usd == 15.0
    assert split.paid_forecast_usd == 5.0


def test_a_credit_that_began_before_the_first_day_counts_from_its_remaining_balance() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 5)}
    spec = cfg.LineSpec(credits=[credit(10.0, start=date(2026, 2, 20), end=date(2026, 3, 31), remaining=2.0)])
    split = credit_split(daily, spec, MARCH, forecast=20.0, mtd=4.0)
    assert split.credit_usd == 2.0
    # The remaining 2 is used up, so nothing more is credited: the 20 forecast less 2 is cash.
    assert split.paid_forecast_usd == 18.0


def test_two_credits_are_used_in_the_order_listed() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    first = credit(10.0, start=MARCH, end=date(2026, 3, 11))
    second = credit(10.0, start=MARCH, end=date(2026, 3, 31))
    split = credit_split(daily, cfg.LineSpec(credits=[first, second]), MARCH, forecast=50.0, mtd=10.0)
    assert split.credit_usd == 10.0
    # The first pays the ten days read and is used up; the second keeps its 10 for the 40 to come.
    assert split.paid_forecast_usd == 30.0


def test_without_a_forecast_the_credit_so_far_is_given_and_paid_is_unknown() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 5)}
    spec = cfg.LineSpec(credits=[credit(10.0)])
    split = credit_split(daily, spec, MARCH, forecast=None, mtd=4.0)
    assert split.credit_usd == 4.0 and split.paid_forecast_usd is None
    split = credit_split(daily, spec, MARCH, forecast=31.0, mtd=None)
    assert split.credit_usd == 4.0 and split.paid_forecast_usd is None


# ----------------------------------------------------------------------------- line forecast


def test_a_fixed_monthly_fee_is_never_below_the_fee() -> None:
    spec = cfg.LineSpec(fixed=cfg.Fixed(monthly_usd=25.0))
    assert line_forecast({}, MARCH, None, 5.0, spec) == 25.0
    assert line_forecast({date(2026, 3, 1): 1.0}, MARCH, date(2026, 3, 1), 1.0, spec) == 25.0


def test_a_daily_fixed_fee_counts_every_day_of_the_month() -> None:
    spec = cfg.LineSpec(fixed=cfg.Fixed(daily_usd=0.1))
    assert line_forecast({}, MARCH, None, 1.0, spec) == 3.1
    february = date(2026, 2, 1)
    assert line_forecast({}, february, None, 1.0, spec) == 2.8


def test_a_stopped_line_is_its_month_to_date() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    spec = cfg.LineSpec(stopped=True)
    # A month to date below the sum of the complete days: the stopped answer is the month to date,
    # never the forecast the days would give.
    assert line_forecast(daily, MARCH, date(2026, 3, 10), 2.0, spec) == 2.0


def test_a_last_complete_day_in_another_month_gives_no_forecast() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    assert line_forecast(daily, MARCH, date(2026, 4, 30), 10.0, cfg.LineSpec()) is None
    assert line_forecast(daily, MARCH, date(2026, 2, 28), 10.0, cfg.LineSpec()) is None


# ----------------------------------------------------------------------------- recent pace


def test_recent_pace_is_the_mean_of_the_last_seven_complete_days() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    assert recent_pace(daily, date(2026, 3, 10), cfg.LineSpec()) == 1.0


def test_recent_pace_is_unknown_for_a_fixed_fee() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    spec = cfg.LineSpec(fixed=cfg.Fixed(monthly_usd=25.0))
    assert recent_pace(daily, date(2026, 3, 10), spec) is None


def test_recent_pace_is_unknown_without_a_complete_day_or_any_day() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    assert recent_pace(daily, None, cfg.LineSpec()) is None
    assert recent_pace({}, date(2026, 3, 10), cfg.LineSpec()) is None


def test_recent_pace_is_unknown_when_one_of_its_seven_days_is_unknown() -> None:
    daily = {date(2026, 3, n): (None if n == 5 else 1.0) for n in range(1, 11)}
    assert recent_pace(daily, date(2026, 3, 10), cfg.LineSpec()) is None


def test_recent_pace_ignores_an_unknown_day_before_the_window() -> None:
    daily = {date(2026, 3, n): (None if n == 1 else 1.0) for n in range(1, 9)}
    assert recent_pace(daily, date(2026, 3, 8), cfg.LineSpec()) == 1.0


def test_recent_pace_does_not_look_past_through_or_count_one_off_days() -> None:
    daily = {date(2026, 3, n): 1.0 for n in range(1, 11)}
    daily[date(2026, 3, 11)] = 100.0  # after through
    assert recent_pace(daily, date(2026, 3, 10), cfg.LineSpec()) == 1.0
    daily[date(2026, 3, 10)] = 50.0  # a one-off day inside the window
    spec = cfg.LineSpec(one_off_days=[10])
    assert recent_pace(daily, date(2026, 3, 10), spec) == 1.0


# ----------------------------------------------------------------------------- fell from


def test_fell_from_gives_the_last_good_day_and_its_amount_on_a_drop_to_zero() -> None:
    d = {n: date(2026, 3, n) for n in range(1, 5)}
    assert fell_from({d[1]: 5.0, d[2]: 9.0, d[3]: 0.0}, d[3]) == (d[2], 9.0)


def test_fell_from_ignores_a_fall_within_the_tolerance_and_an_unknown_day() -> None:
    d = {n: date(2026, 3, n) for n in range(1, 4)}
    assert fell_from({d[1]: 5.0, d[2]: 9.0, d[3]: 8.995}, d[3]) is None
    assert fell_from({d[1]: 5.0, d[2]: 9.0, d[3]: None}, d[3]) is None


def test_fell_from_does_not_look_at_a_day_after_the_one_asked_for() -> None:
    d = {n: date(2026, 3, n) for n in range(1, 5)}
    trend = {d[1]: 5.0, d[2]: 9.0, d[3]: 0.0, d[4]: 100.0}
    assert fell_from(trend, d[3]) == (d[2], 9.0)


# ----------------------------------------------------------------------------- trend line


def test_trend_line_uses_the_last_good_amount_for_the_forecast_and_keeps_the_reading() -> None:
    trend = {date(2026, 3, 1): 1.0, date(2026, 3, 2): 2.0}
    line = Line("vendor_a", "vendor_a", "Vendor A", 40.0, 0.0, None, 3)
    spec = cfg.LineSpec(credits=[credit(40.0, start=MARCH, end=date(2026, 3, 15))])
    out = trend_line(line, trend, date(2026, 3, 3), spec)
    assert out.mtd_usd == 0.0  # the fallen amount is kept as read
    assert out.forecast_usd == 31.0  # 2 through the 2nd plus 29 days at 1.0
    assert out.credit_usd == 2.0
    # 29 to come, 12 of 28 days covered by the credit: 29 * 12 / 28 = 12.428571; 31 - 2 - 12.43.
    assert out.paid_forecast_usd == pytest.approx(16.57, abs=0.01)


# ----------------------------------------------------------------------------- trend daily


def test_trend_daily_marks_the_day_after_an_unknown_one_unknown_too() -> None:
    d = {n: date(2026, 3, n) for n in range(1, 5)}
    assert trend_daily({d[1]: 5.0, d[2]: None, d[3]: 10.0, d[4]: 12.0}) == {
        d[1]: 5.0,
        d[2]: None,
        d[3]: None,
        d[4]: 2.0,
    }
