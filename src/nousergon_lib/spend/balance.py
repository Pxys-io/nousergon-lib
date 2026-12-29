"""Prepaid credits: is one nearly empty?

A prepaid credit that runs out stops every caller at once, and the callers cannot report it: they fail on the
provider's refusal. So each configured balance is one ``balance:<line>`` measurement of the spend monitor's
check, beside its month-to-date lines, and it alerts through the same record and the same Healthchecks entry.

``attention`` while the account is suspended, while what is left is at or under ``floor_usd``, or while it lasts
fewer than ``warn_days`` at the burn; for a recorded credit also from ``warn_days`` days before it expires, that
day included. Unlike a budget threshold, this stays ``attention`` until someone tops the credit up, because the
condition stands.

* ``deepinfra_balance`` reads the account each run. The burn is how far the balance fell per day over the stored
  readings of the last ``burn_days``. A rise is a top-up, and the readings before it say nothing about the
  credit now, so once one rises the burn is measured only from the reading after the last rise. Until those
  readings span ``min_burn_hours`` the burn is not known, and the detail says so; a balance that has not fallen
  since a top-up is not known either, never "nothing was spent". A burn still not known after ``burn_days``
  makes the line unknown instead of ok, though ``attention`` for the floor or a suspension wins over unknown. A
  balance that cannot be read now is stated from its last good reading, so the check makes it unknown after
  ``max_unread_hours``.

  Known limit: a top-up smaller than the spend between two readings shows only as a smaller fall, so balances
  alone cannot see it and the burn reads low for that interval. The floor still catches a credit near empty.
* ``published_balance`` reads a balance that another job publishes in S3, at the time that job read it, and
  measures the burn the same way. A publisher that stops leaves its last reading, which turns unknown after
  ``max_unread_hours``.
* ``recorded_balance`` is for a credit no key we hold can read. What is left now is the recorded balance less
  the recorded burn since it was read. It is ``unknown`` once the record is older than ``max_record_days``.
* ``granted_credit`` is a granted API credit whose balance no key can read. Spent is the successful calls to
  the matching provider in the newest router spend export since the grant. An empty credit is normal and
  stays ``ok``; only spending more than $1 beyond it is ``attention`` and pages, because that is charged to
  the card. It is ``unknown`` when the newest export cannot be read or is older than 2 days.
"""

from __future__ import annotations

import math
import re
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Literal

from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.run_check import Measurement
from nousergon_lib.spend.meters import Secret, deepinfra_balance, published_balance, router_export
from nousergon_lib.spend.models import (
    BalanceReading,
    BalanceRow,
    DeepInfraBalanceSource,
    GrantedCreditSource,
    PublishedBalanceSource,
    RecordedBalanceSource,
    SpendError,
)
from nousergon_lib.spend.values import iso_time, number

DAY = timedelta(days=1)
State = Literal["ok", "attention", "unknown"]
_EXPORT_NAME = re.compile(r"^router-spend-.*\.json\.gz$")
_KEY_TIME = re.compile(r"(\d{4})-?(\d{2})-?(\d{2})(?:[T_-]?(\d{2}):?(\d{2}):?(\d{2})?Z?)?")


def _reason(exc: Exception) -> str:
    return str(exc) if isinstance(exc, SpendError) else failure_location(exc)


def read_balance(
    source: DeepInfraBalanceSource | PublishedBalanceSource,
    before: BalanceRow | None,
    now: datetime,
    secret: Secret,
    fetch: Callable[[str], bytes] | None = None,
) -> BalanceRow:
    """This run's row: the stored readings of the burn window, and this run's when it could be read. A
    published balance is read at the publisher's own time, and a reading no newer than the last is not kept
    again, so a publisher that stopped ages into unknown instead of looking current."""
    kept = [reading for reading in (before.readings if before else []) if now - reading.at <= source.burn_days * DAY]
    error = None
    try:
        if isinstance(source, PublishedBalanceSource):
            if fetch is None:
                raise SpendError("no S3 reader was given")
            usd, at = published_balance(source, fetch)
            if at > now:
                raise SpendError(f"{source.at_field} is later than this run")
            if not kept or at > kept[-1].at:
                kept.append(BalanceReading(at=at, usd=usd, suspended=False))
        else:
            usd, suspended = deepinfra_balance(source, secret)
            kept.append(BalanceReading(at=now, usd=usd, suspended=suspended))
    except Exception as exc:  # noqa: BLE001 - one unreadable balance must not hide another line
        error = _reason(exc)
    since = None
    if burn_per_day(kept, source.min_burn_hours) is None:
        since = (before.burn_unknown_since if before else None) or now
    return BalanceRow(
        key=source.line,
        label=source.label,
        status="error" if error else "ok",
        error=error,
        readings=kept,
        burn_unknown_since=since,
    )


def burn_per_day(readings: list[BalanceReading], min_hours: float) -> float | None:
    """Dollars a day by which the balance fell since the last top-up in the readings, or over all of them.

    A top-up is a reading higher than the one before. ``None`` while the readings since it span fewer than
    ``min_hours``, and while the balance has not fallen since it. A top-up smaller than the spend in its
    interval is a fall, so it lowers the burn: balances alone cannot tell it apart.
    """
    first = max((i for i in range(1, len(readings)) if readings[i].usd > readings[i - 1].usd), default=0)
    since = readings[first:]
    if len(since) < 2:
        return None
    span = since[-1].at - since[0].at
    if span <= timedelta(0) or span < timedelta(hours=min_hours):
        return None
    fallen = since[0].usd - since[-1].usd
    if first and fallen <= 0:
        return None
    return fallen / (span / DAY)


def judge(
    usd: float,
    burn: float | None,
    source: DeepInfraBalanceSource | PublishedBalanceSource | RecordedBalanceSource,
    *,
    measured: bool = True,
) -> tuple[State, str]:
    """The state and the words for what is left, at the burn. ``measured`` is false for a burn a person stated."""
    left = f"${usd:,.2f} left"
    if burn is None:
        detail = f"{left}; the burn is not measured yet"
        days = None
    elif burn <= 0:
        detail, days = f"{left}; {'nothing was spent' if measured else 'no burn is expected'}", None
    else:
        days = max(usd, 0.0) / burn
        detail = f"{left}, about {days:.1f} days at ${burn:,.2f} a day"
    if usd <= source.floor_usd or (days is not None and days < source.warn_days):
        return "attention", f"{detail}. Top it up before it runs out: every caller stops when it does"
    return "ok", detail


def state_deepinfra(
    source: DeepInfraBalanceSource | PublishedBalanceSource, row: BalanceRow | None, now: datetime
) -> Measurement:
    """The state of a balance read each run: DeepInfra's own, or one another job publishes."""
    key = f"balance:{source.line}"
    last = row.readings[-1] if row and row.readings else None
    if last is None:
        error = row.error if row else "not read"
        return Measurement(
            key=key,
            state="unknown",
            detail=f"{source.label}: no good reading ({error})",
            observed_at=now,
            max_age=timedelta(hours=source.max_unread_hours),
            final_at=now,
        )
    burn = burn_per_day(row.readings if row else [], source.min_burn_hours)
    state, detail = judge(last.usd, burn, source)
    since = row.burn_unknown_since if row else None
    if burn is None and state == "ok" and since is not None and now - since > source.burn_days * DAY:
        state = "unknown"
        detail = (
            f"{detail}, and has not been since {since:%Y-%m-%d %H:%M} UTC. "
            "The readings are too sparse to measure it: see why the balance is not read each run"
        )
    if last.suspended:
        state, detail = "attention", f"DeepInfra has suspended the account; {detail}"
    if row and row.status == "error":
        detail = f"not read ({row.error}); at {last.at:%Y-%m-%d %H:%M} UTC: {detail}"
    return Measurement(
        key=key,
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=last.at,
        max_age=timedelta(hours=source.max_unread_hours),
        final_at=last.at,
        pages=True,
    )


def state_recorded(source: RecordedBalanceSource, now: datetime) -> Measurement:
    key, age = f"balance:{source.line}", now - source.recorded_at
    recorded = f"{source.recorded_at.astimezone(timezone.utc):%Y-%m-%d %H:%M} UTC"
    state: State
    if age > source.max_record_days * DAY or age < -timedelta(hours=1):
        state = "unknown"
        detail = (
            f"the balance recorded at {recorded} is {age / DAY:.1f} days old. "
            "Read it on the provider's page and record it again"
        )
    elif source.expires_on is not None and now.date() > source.expires_on:
        state = "attention"
        detail = (
            f"the credit expired on {source.expires_on:%Y-%m-%d}, so nothing is left of it. "
            "Top it up or remove it from the config"
        )
    else:
        usd = source.balance_usd - source.burn_usd_per_day * max(age / DAY, 0.0)
        state, detail = judge(usd, source.burn_usd_per_day, source, measured=False)
        detail = f"about {detail} (estimated from the balance recorded at {recorded})"
        if source.expires_on is not None and (source.expires_on - now.date()).days <= source.warn_days:
            state = "attention"
            detail += f". The credit expires on {source.expires_on:%Y-%m-%d}"
    # Stated at the run's time: the record's own age is judged above, and fails closed to unknown.
    return Measurement(
        key=key,
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=now,
        max_age=timedelta(hours=1),
        final_at=now,
        pages=True,
    )


def _key_time(key: str) -> datetime | None:
    match = _KEY_TIME.search(key.rsplit("/", 1)[-1])
    if match is None:
        return None
    year, month, day, hour, minute, second = (int(part or 0) for part in match.groups())
    try:
        return datetime(year, month, day, hour, minute, second, tzinfo=timezone.utc)
    except ValueError:
        return None


def _select_export(objects: list[tuple[str, datetime]]) -> tuple[str, datetime] | None:
    candidates = [(key, modified) for key, modified in objects if _EXPORT_NAME.match(key.rsplit("/", 1)[-1])]
    if not candidates:
        return None
    parsed = {key: at for key, _ in candidates if (at := _key_time(key)) is not None}
    if len(parsed) == len(candidates):
        return max(candidates, key=lambda item: (parsed[item[0]], item[0]))
    return max(candidates, key=lambda item: (item[1], item[0]))


def _granted_spent(source: GrantedCreditSource, records: list[dict[str, object]], now: datetime) -> tuple[float, float]:
    since = source.granted_at.astimezone(timezone.utc)
    recent_start = now.astimezone(timezone.utc) - timedelta(days=3)
    spent: list[float] = []
    recent: list[float] = []
    for record in records:
        if record.get("status") != "success":
            continue
        model = record.get("model_served")
        if not isinstance(model, str) or source.provider_match not in model:
            continue
        amount = number(record.get("spend_usd"))
        if amount is None or amount < 0:
            continue
        started = iso_time(record.get("started_at"), assume_utc=True)
        if started is None:
            continue
        started = started.astimezone(timezone.utc)
        if started < since:
            continue
        spent.append(amount)
        if recent_start <= started <= now.astimezone(timezone.utc):
            recent.append(amount)
    return round(math.fsum(spent), 6), round(math.fsum(recent) / 3.0, 6)


def read_granted_credit(
    source: GrantedCreditSource,
    now: datetime,
    list_objects: Callable[[str], list[tuple[str, datetime]]],
    fetch: Callable[[str], bytes],
) -> BalanceRow:
    """This run's row from the newest router spend export under ``router_export``. A missing, unreadable or
    stale export leaves an error on the row, and its state is unknown."""
    granted = source.amount_usd
    spent: float | None = None
    left: float | None = None
    used: float | None = None
    pace: float | None = None
    exported: datetime | None = None
    error = None
    try:
        selected = _select_export(list_objects(source.router_export))
        if selected is None:
            raise SpendError("no router spend export was found")
        key, modified = selected
        bucket = source.router_export.removeprefix("s3://").partition("/")[0]
        content = fetch(f"s3://{bucket}/{key}")
        at, records = router_export(content, _key_time(key) or modified)
        if at > now + timedelta(minutes=5):
            raise SpendError("the newest export is later than this run")
        spent, pace = _granted_spent(source, records, now)
        left = round(max(0.0, granted - spent), 6)
        used = round(spent / granted * 100, 6) if granted > 0 else 0.0
        exported = at
        age = now - at
        if age > 2 * DAY:
            raise SpendError(f"the newest export is older than 2 days ({age / DAY:.1f} days old)")
        if at < source.granted_at.astimezone(timezone.utc):
            raise SpendError("the newest export is older than the grant")
    except Exception as exc:  # noqa: BLE001 - one unreadable credit must not hide another line
        error = _reason(exc)
    return BalanceRow(
        key=source.line,
        label=source.label,
        status="error" if error else "ok",
        error=error,
        readings=[],
        granted_usd=granted,
        spent_usd=spent,
        left_usd=left,
        used_percent=used,
        pace_usd_per_day=pace,
        exported_at=exported,
    )


def state_granted_credit(source: GrantedCreditSource, row: BalanceRow | None, now: datetime) -> Measurement:
    """The granted credit's row as a measurement. Being used up is normal; exceeding the grant by more than
    $1 is the only condition that pages."""
    key = f"balance:{source.line}"
    if (
        row is None
        or row.status == "error"
        or row.error is not None
        or row.granted_usd is None
        or row.spent_usd is None
        or row.left_usd is None
        or row.used_percent is None
    ):
        reason = row.error if row and row.error else "not read"
        return Measurement(
            key=key,
            state="unknown",
            detail=f"{source.label}: not read ({reason})",
            observed_at=now,
            max_age=timedelta(hours=1),
            final_at=now,
        )
    granted, spent, left, used = row.granted_usd, row.spent_usd, row.left_usd, row.used_percent
    detail = f"${granted:,.2f} granted, ${spent:,.2f} spent, ${left:,.2f} left, {used:.0f}% used"
    if row.pace_usd_per_day is not None:
        if row.pace_usd_per_day > 0:
            days = left / row.pace_usd_per_day
            detail += f"; about {days:.1f} days at ${row.pace_usd_per_day:,.2f} a day (last 3 days)"
        else:
            detail += "; nothing spent in the last 3 days"
    over = spent - granted
    state: State = "ok"
    pages = False
    if over > 1.0:
        state, pages = "attention", True
        detail += f"; ${over:,.2f} beyond the credit, charged to the card"
    elif source.expires_at is not None and now > source.expires_at:
        expiry = source.expires_at.astimezone(timezone.utc)
        detail += f"; expired at {expiry:%Y-%m-%d %H:%M} UTC"
    elif spent >= granted:
        detail += "; used up; the model is passed over"
    return Measurement(
        key=key,
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=now,
        max_age=timedelta(hours=1),
        final_at=now,
        pages=pages,
    )
