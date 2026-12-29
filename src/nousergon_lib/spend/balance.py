"""Prepaid credits: is one nearly empty?

A prepaid credit that runs out stops every caller at once, and the callers cannot report it: they fail on the
provider's refusal. So each configured balance is one ``balance:<line>`` measurement of the spend monitor's
check, beside its month-to-date lines, and it alerts through the same record and the same Healthchecks entry.

``attention`` while the account is suspended, while what is left is at or under ``floor_usd``, or while it lasts
fewer than ``warn_days`` at the burn; for a recorded credit also from ``warn_days`` days before it expires, that
day included. A measured balance pages on the first run of a low spell and then stays ``attention`` without
paging; a top-up or a return to ``ok`` ends the spell. The floor and a suspension page every run. With
``by_caller`` the detail also names the top callers in the router's spend export over the burn window, and the
rest as "not through the router".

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
"""

from __future__ import annotations

import gzip
import json
import math
import re
import zlib
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from typing import Literal, cast

from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.run_check import Measurement
from nousergon_lib.spend.meters import Secret, deepinfra_balance, published_balance
from nousergon_lib.spend.models import (
    BalanceReading,
    BalanceRow,
    BalanceSource,
    ByCaller,
    DeepInfraBalanceSource,
    PublishedBalanceSource,
    RecordedBalanceSource,
    SpendError,
)
from nousergon_lib.spend.values import iso_time, number

DAY = timedelta(days=1)
State = Literal["ok", "attention", "unknown"]
_EXPORT_NAME = re.compile(r"^router-spend-.*\.json\.gz$")
_DATE_IN_NAME = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
_STAMP_IN_NAME = re.compile(r"router-spend-(\d{4})(\d{2})(\d{2})T")


def _reason(exc: Exception) -> str:
    return str(exc) if isinstance(exc, SpendError) else failure_location(exc)


def _fresh_reading(now: datetime, at: datetime, source: DeepInfraBalanceSource | PublishedBalanceSource) -> bool:
    return now - at <= timedelta(hours=source.max_unread_hours)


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
    top_up = False
    try:
        if isinstance(source, PublishedBalanceSource):
            if fetch is None:
                raise SpendError("no S3 reader was given")
            usd, at = published_balance(source, fetch)
            if at > now:
                raise SpendError(f"{source.at_field} is later than this run")
            if not kept or at > kept[-1].at:
                # A stale publisher's reading will be rejected by the run check; it must not end the spell.
                top_up = bool(kept) and usd > kept[-1].usd and _fresh_reading(now, at, source)
                kept.append(BalanceReading(at=at, usd=usd, suspended=False))
        else:
            usd, suspended = deepinfra_balance(source, secret)
            top_up = bool(kept) and usd > kept[-1].usd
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
        low_paged=False if top_up else (before.low_paged if before else False),
        low_pending_at=None if top_up else (before.low_pending_at if before else None),
    )


def _since_top_up(readings: list[BalanceReading]) -> list[BalanceReading]:
    first = max((i for i in range(1, len(readings)) if readings[i].usd > readings[i - 1].usd), default=0)
    return readings[first:]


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


def judge(usd: float, burn: float | None, source: BalanceSource, *, measured: bool = True) -> tuple[State, str]:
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


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    found: dict[str, object] = {}
    for key, value in pairs:
        if key in found:
            raise SpendError("a router spend export has a duplicate key")
        found[key] = value
    return found


def _spend_records(data: bytes) -> list[object]:
    try:
        parsed: object = json.loads(gzip.decompress(data), object_pairs_hook=_unique_object)
    except SpendError:
        raise
    except (OSError, EOFError, ValueError, zlib.error) as exc:
        raise SpendError("a router spend export could not be read") from exc
    if not isinstance(parsed, dict):
        raise SpendError("a router spend export is not a JSON object")
    records = cast("Mapping[str, object]", parsed).get("spend_records")
    if not isinstance(records, list):
        raise SpendError("a router spend export has no spend_records list")
    return cast("list[object]", records)


def _export_date(key: str) -> date | None:
    parts = key.split("/")
    name = parts[-1]
    match = _DATE_IN_NAME.search(name) or _STAMP_IN_NAME.search(name)
    if match is not None:
        try:
            return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
        except ValueError:
            return None
    for index in range(len(parts) - 2):
        year, month, day = parts[index : index + 3]
        if (
            len(year) == 4
            and len(month) == 2
            and len(day) == 2
            and year.isdigit()
            and month.isdigit()
            and day.isdigit()
        ):
            try:
                return date(int(year), int(month), int(day))
            except ValueError:
                return None
    return None


def _select_exports(keys: Sequence[str], start: datetime, end: datetime) -> list[str]:
    if len(keys) != len(set(keys)):
        raise SpendError("the router spend export listed a key twice")
    exports = [key for key in keys if _EXPORT_NAME.match(key.rsplit("/", 1)[-1])]
    if not exports:
        raise SpendError("no router spend export covers the burn window")
    dated = [(key, _export_date(key)) for key in exports]
    dates = [(key, day) for key, day in dated if day is not None]
    if not dates:
        return exports
    by_date: dict[date, str] = {}
    for key, day in dates:
        if day in by_date:
            raise SpendError("more than one router spend export covers a date")
        by_date[day] = key
    end_day = end.date()
    if max(by_date) < end_day - timedelta(days=1):
        raise SpendError("the router spend export is stale for the burn window")
    first_day = start.date() - timedelta(days=1)
    relevant = [key for key, day in dated if day is None or first_day <= day <= end_day]
    covered = sorted(day for day in by_date if first_day <= day <= end_day)
    if covered:
        expected = {covered[0] + timedelta(days=offset) for offset in range((covered[-1] - covered[0]).days + 1)}
        if not expected.issubset(set(covered)):
            raise SpendError("a daily router spend export is missing from the burn window")
    if not relevant:
        raise SpendError("no router spend export covers the burn window")
    return relevant


def _caller_breakdown(
    by_caller: ByCaller,
    readings: list[BalanceReading],
    fetch: Callable[[str], bytes],
    list_keys: Callable[[str], list[str]],
) -> str:
    since = _since_top_up(readings)
    if len(since) < 2:
        raise SpendError("the burn window has too few readings")
    start = since[0].at.astimezone(timezone.utc)
    end = since[-1].at.astimezone(timezone.utc)
    burn = since[0].usd - since[-1].usd
    if end <= start or burn <= 0:
        raise SpendError("the burn window has too few readings")
    try:
        keys = list_keys(by_caller.prefix)
    except SpendError as exc:
        raise SpendError(f"the router spend export could not be listed: {exc}") from exc
    except Exception as exc:  # noqa: BLE001 - fail closed with a safe message
        raise SpendError(f"the router spend export could not be listed ({failure_location(exc)})") from exc
    relevant = _select_exports(keys, start, end)
    bucket = by_caller.prefix.removeprefix("s3://").partition("/")[0]
    by_name: dict[str, float] = {}
    for key in relevant:
        try:
            data = fetch(f"s3://{bucket}/{key}")
        except SpendError as exc:
            raise SpendError(f"a router spend export could not be read: {exc}") from exc
        except Exception as exc:  # noqa: BLE001 - fail closed with a safe message
            raise SpendError(f"a router spend export could not be read ({failure_location(exc)})") from exc
        for item in _spend_records(data):
            if not isinstance(item, dict):
                raise SpendError("a router spend record is not a JSON object")
            record = cast("Mapping[str, object]", item)
            status = record.get("status")
            if not isinstance(status, str):
                raise SpendError("a router spend record has no status")
            if status != "success":
                continue
            served = record.get("model_served")
            if not isinstance(served, str):
                raise SpendError("a router spend record has no model_served")
            if by_caller.provider_match not in served:
                continue
            at = iso_time(record.get("started_at"), assume_utc=True)
            if at is None:
                raise SpendError("a router spend record has no usable started_at")
            at = at.astimezone(timezone.utc)
            spend = number(record.get("spend_usd"))
            if spend is None or spend < 0:
                raise SpendError("a router spend record has no usable spend_usd")
            raw = record.get("consumer")
            if raw is None:
                consumer = "(unnamed)"
            elif isinstance(raw, str):
                consumer = raw or "(unnamed)"
            else:
                raise SpendError("a router spend record has no usable consumer")
            if not start <= at <= end or spend == 0:
                continue
            total = by_name.get(consumer, 0.0) + spend
            if not math.isfinite(total):
                raise SpendError("a router spend record has no usable spend_usd")
            by_name[consumer] = total
    ranked = sorted(by_name.items(), key=lambda pair: (-pair[1], pair[0]))
    pieces: list[str] = []
    shown = 0
    for consumer, amount in ranked[:5]:
        dollars = round(amount)
        shown += dollars
        pieces.append(f"{consumer} ${dollars:,.0f}")
    if len(ranked) > 5:
        others = round(sum(amount for _, amount in ranked[5:]))
        shown += others
        pieces.append(f"others ${others:,.0f}")
    if sum(by_name.values()) >= burn:
        rest = 0
    else:
        rest = max(0, round(burn) - shown)
    pieces.append(f"not through the router ${rest:,.0f}")
    return ", ".join(pieces)


def state_deepinfra(
    source: DeepInfraBalanceSource | PublishedBalanceSource,
    row: BalanceRow | None,
    now: datetime,
    fetch: Callable[[str], bytes] | None = None,
    list_keys: Callable[[str], list[str]] | None = None,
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
    if source.by_caller is not None and burn is not None and burn > 0 and row is not None:
        try:
            if fetch is None or list_keys is None:
                raise SpendError("no S3 reader was given")
            breakdown = _caller_breakdown(source.by_caller, row.readings, fetch, list_keys)
        except Exception as exc:  # noqa: BLE001 - a missing breakdown must not look like zero router spend
            detail = f"{detail}; caller spend could not be read ({_reason(exc)})"
            if not (last.suspended or last.usd <= source.floor_usd):
                state = "unknown"
        else:
            detail = f"{detail}; spend by caller: {breakdown}"
    paged_before = row.low_paged if row else False
    pages = state == "attention" and (last.suspended or last.usd <= source.floor_usd or not paged_before)
    return Measurement(
        key=key,
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=last.at,
        max_age=timedelta(hours=source.max_unread_hours),
        final_at=last.at,
        pages=pages,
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
