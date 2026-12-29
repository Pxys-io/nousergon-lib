"""Read each configured line's month-to-date spend, keep it in one document, and run it as one check.

``python -m nousergon_lib.spend.monitor --config FILE --publish`` runs once; a timer repeats it. Without
``--publish`` it reads and prints, and writes nothing. :mod:`nousergon_lib.run_check` derives the verdict,
publishes the record and sets the exit status. This module states:

* ``line:NAME``, each configured line. ``attention`` when this month's last good reading is past a
  threshold that no published record has reported yet, or when a line with ``daily_alert_usd`` first
  reaches that day's spend figure. The row keeps the UTC day's starting month-to-date and whether its
  warning was reported, so a restart neither repeats nor loses the day. The document says how far reporting got, and
  that moves only after a record that is not ``error`` is stored, so a failure or a kill repeats a
  report and never loses it. After that the line is ``ok``: ``ok`` means "nothing new to act on", and the detail always gives the
  share of the budget spent. ``unknown`` when the stored document is unreadable, because then nothing
  can say what is new, and when the line was never read. A line that cannot be read now is stated from
  its last good reading, with that reading's own time, so ``run_check`` makes it unknown once that is
  older than ``max_unread_hours``.
* ``balance:NAME``, each configured prepaid credit: :mod:`nousergon_lib.spend.balance` says when it is
  ``attention``. Its readings are kept in the same document.
* ``document``. ``unknown`` when it could not be read or written. The figures are in the lines anyway.

The YAML config is :class:`nousergon_lib.spend.models.SpendConfig`. The caller needs read, write and list permission
on the prefix of the document. A threshold passed after the month's last run is not reported.

A figure below one read earlier in the month counts as unread. If the provider really corrected its bill, delete the
month's document: every line then reports again each threshold that it is past.

While the check already fails, a service that sends a message only when the status changes says nothing about a new
threshold. Read the record.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Literal, cast
from uuid import uuid4

from krepis.agent_slot.secret_files import ssm_secret
from krepis.aws_region import resolve_region

from nousergon_lib import rehearsal
from nousergon_lib.config_refusal import config_refusal
from nousergon_lib.fleet_check_result import failure_location, key_for
from nousergon_lib.run_check import Measurement, run_check
from nousergon_lib.spend.balance import read_balance, state_deepinfra, state_recorded
from nousergon_lib.spend.meters import Secret, deepinfra
from nousergon_lib.spend.models import (
    BalanceRow,
    DeepInfraBalanceSource,
    DeepInfraSource,
    Document,
    LastRead,
    PublishedBalanceSource,
    RecordedBalanceSource,
    Row,
    SpendConfig,
    SpendError,
)
from nousergon_lib.spend.store import DocumentStore
from nousergon_lib.step_log import step_log
from nousergon_lib.yaml_strict import safe_load_unique

#: A run that takes longer than this has not shown that its document is current.
MAX_AGE = timedelta(hours=1)


def _reason(exc: Exception) -> str:
    return str(exc) if isinstance(exc, SpendError) else failure_location(exc)


def _period(at: datetime) -> str:
    return at.astimezone(timezone.utc).strftime("%Y-%m")


def passed(source: DeepInfraSource, row: Row, now: datetime) -> list[float]:
    """The thresholds the month's last good reading is past and no published record has reported."""
    if row.last_read is None or _period(row.last_read.at) != _period(now):
        return []
    return [
        percent
        for percent in sorted(source.alert_at_percent)
        if row.reported_percent < percent <= row.last_read.percent
    ]


def _day(at: datetime) -> str:
    return at.astimezone(timezone.utc).date().isoformat()


def _day_baseline(now: datetime, amount: float) -> float:
    return 0.0 if now.astimezone(timezone.utc).date().day == 1 else amount


def _decimal(amount: float) -> Decimal:
    return Decimal(str(amount))


def _spent(mtd: float, start: float) -> Decimal:
    return _decimal(mtd) - _decimal(start)


def _crossed_detail(crossed: list[float]) -> str:
    return (
        f". It passed {', '.join(f'{percent:g}%' for percent in crossed)}: "
        "slow or stop its callers, or raise its budget"
    )


def _daily_condition(day: str) -> str:
    return f"spend_daily:{day}"


def _daily_warning(source: DeepInfraSource, row: Row, now: datetime) -> tuple[str, Decimal] | None:
    alert = source.daily_alert_usd
    if alert is None or row.daily_reported or row.status != "ok":
        return None
    if row.daily_pending_day is not None and row.daily_pending_usd is not None:
        return row.daily_pending_day, _decimal(row.daily_pending_usd)
    day = row.day
    if day is None or day != _day(now) or row.day_start_mtd_usd is None or row.mtd_cost_usd is None:
        return None
    spent = _spent(row.mtd_cost_usd, row.day_start_mtd_usd)
    return (day, spent) if spent >= _decimal(alert) else None


def daily_passed(source: DeepInfraSource, row: Row, now: datetime) -> float | None:
    """Today's spend when it first reaches ``daily_alert_usd`` and no published record has reported it."""
    warning = _daily_warning(source, row, now)
    return float(warning[1]) if warning is not None else None


def _crossed_before(source: DeepInfraSource, before: Row | None) -> Decimal | None:
    alert = source.daily_alert_usd
    if (
        alert is None
        or before is None
        or before.daily_reported
        or before.day is None
        or before.day_start_mtd_usd is None
        or before.last_read is None
        or _day(before.last_read.at) != before.day
    ):
        return None
    spent = _spent(before.last_read.mtd_cost_usd, before.day_start_mtd_usd)
    return spent if spent >= _decimal(alert) else None


def read_line(source: DeepInfraSource, before: Row | None, now: datetime, secret: Secret) -> Row:
    """This run's row. ``before`` is the stored one; how far it was reported counts only in its own month."""
    cost, error, last, reported = None, None, before and before.last_read, 0.0
    day = day_start = daily_reported = pending_day = pending_usd = None
    if source.daily_alert_usd is not None and before is not None:
        day, day_start, daily_reported = before.day, before.day_start_mtd_usd, before.daily_reported
        pending_day, pending_usd = before.daily_pending_day, before.daily_pending_usd
    this_month = last is not None and _period(last.at) == _period(now)
    if before is not None and this_month:
        reported = before.reported_percent
    try:
        amount = deepinfra(source, now, secret)
        if last is not None and this_month and amount < last.mtd_cost_usd:
            raise SpendError(
                "it says less than was read earlier this month. If the provider corrected it, delete "
                "this month's document"
            )
        cost, last = amount, LastRead(at=now, mtd_cost_usd=amount, budget_usd=source.budget_usd)
        reported = min(reported, last.percent)  # a raised budget: its thresholds can be passed again
        if source.daily_alert_usd is not None:
            today = _day(now)
            if day is None:
                day, day_start, daily_reported = today, _day_baseline(now, amount), False
            elif day != today:
                if pending_day is None:
                    crossed = _crossed_before(source, before)
                    if crossed is not None:
                        pending_day, pending_usd = day, float(crossed)
                day, day_start, daily_reported = today, _day_baseline(now, amount), False
            if pending_day is None and not daily_reported and day_start is not None:
                spent = _spent(amount, day_start)
                if spent >= _decimal(source.daily_alert_usd):
                    pending_day, pending_usd = today, float(spent)
    except Exception as exc:  # noqa: BLE001 - one unreadable line must not hide another
        error = _reason(exc)
    return Row(
        key=source.line,
        label=source.label,
        status="error" if error else "ok",
        mtd_cost_usd=cost,
        budget_usd=source.budget_usd,
        error=error,
        last_read=last,
        reported_percent=reported,
        day=day,
        day_start_mtd_usd=day_start,
        daily_reported=daily_reported,
        daily_pending_day=pending_day,
        daily_pending_usd=pending_usd,
    )


def state_line(source: DeepInfraSource, row: Row, now: datetime, *, comparable: bool) -> Measurement:
    """What one line says. ``comparable`` is false when what was stored before could not be read."""
    last = row.last_read
    state: Literal["ok", "attention", "unknown"] = "ok"
    condition: str | None = None
    if last is None:
        state, detail = "unknown", f"no good reading ({row.error}). Fix the line's API key or meter"
    else:
        base = f"${last.mtd_cost_usd:,.2f} of ${last.budget_usd:,.2f}, {last.percent:.0f}% of the month's budget"
        detail = base
        if row.status == "error":
            detail = f"not read ({row.error}); at {last.at:%Y-%m-%d %H:%M} UTC it was {base}"
        if not comparable:
            state, detail = "unknown", f"{detail}; the last reading is unreadable, so this cannot say what is new"
        elif source.daily_alert_usd is not None and row.status == "error":
            state, detail = "unknown", f"{detail}; the day's spend is unknown"
        elif source.daily_alert_usd is not None and (warning := _daily_warning(source, row, now)) is not None:
            state = "attention"
            day, spent = warning
            condition = _daily_condition(day)
            when = "today" if day == _day(now) else f"on {day}"
            detail = (
                f"${spent:,.2f} spent {when} (UTC), over the ${source.daily_alert_usd:,.2f} daily warning. {base}"
            )
            if crossed := passed(source, row, now):
                detail += _crossed_detail(crossed)
        elif crossed := passed(source, row, now):
            state = "attention"
            detail += _crossed_detail(crossed)
    at = last.at if last else now
    return Measurement(
        key=f"line:{source.line}",
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=at,
        max_age=timedelta(hours=source.max_unread_hours),
        final_at=at,
        pages=True,
        condition=condition,
    )


def _published_daily(store: DocumentStore, config: SpendConfig, line: str, day: str) -> bool:
    key = rehearsal.namespaced_key(key_for(config.check_id), rehearsal.rehearsal_token())
    try:
        found: object = json.loads(store.fetch(f"s3://{config.checks_bucket}/{key}"))
    except Exception:  # noqa: BLE001 - an unreadable record cannot say the warning was published
        return False
    if not isinstance(found, dict):
        return False
    findings = cast("dict[str, object]", found).get("findings")
    if not isinstance(findings, list):
        return False
    return any(
        isinstance(finding, dict)
        and cast("dict[str, object]", finding).get("key") == f"line:{line}"
        and cast("dict[str, object]", finding).get("condition") == _daily_condition(day)
        for finding in cast("list[object]", findings)
    )


def measure(
    config: SpendConfig, store: DocumentStore, now: datetime, run_id: str, secret: Secret, *, publish: bool
) -> tuple[list[Measurement], Document | None]:
    """Read every line, write the document, then state each line and the document. ``now`` is taken
    before any read, so no figure is given a newer time than it has. Also returns the document to store
    once the check's record is published, if a line passed a threshold: the same one, marked as reported."""
    stored: Document | None = None
    unread = unwritten = ""
    try:
        stored = store.load(now)
    except Exception as exc:  # noqa: BLE001 - stated below, beside what the lines say
        unread = f"the stored document could not be read. It is left as it is until someone repairs or deletes it: {_reason(exc)}"
    before = {row.key: row for row in stored.providers} if stored else {}
    rows: list[Row] = []
    for source in config.sources:
        prior = before.get(source.line)
        row = read_line(source, prior, now, secret)
        alert = source.daily_alert_usd
        if (
            alert is not None
            and prior is not None
            and prior.daily_pending_day is not None
            and not prior.daily_reported
            and row.daily_pending_day is not None
            and not row.daily_reported
            and _published_daily(store, config, source.line, row.daily_pending_day)
        ):
            pending_day = row.daily_pending_day
            published_updates: dict[str, object] = {"daily_pending_day": None, "daily_pending_usd": None}
            if pending_day == row.day:
                published_updates["daily_reported"] = True
            row = row.model_copy(update=published_updates)
            if row.day == _day(now) and not row.daily_reported and row.day_start_mtd_usd is not None:
                if row.status == "ok" and row.mtd_cost_usd is not None:
                    spent = _spent(row.mtd_cost_usd, row.day_start_mtd_usd)
                    if spent >= _decimal(alert):
                        row = row.model_copy(
                            update={"daily_pending_day": row.day, "daily_pending_usd": float(spent)}
                        )
        rows.append(row)
        step_log(config.check_id, "read", run_id, line=row.key, mtd_cost_usd=row.mtd_cost_usd, error=row.error)
    stored_balances = {row.key: row for row in stored.balances} if stored else {}
    balances: dict[str, BalanceRow] = {}
    for source in config.balances:
        if isinstance(source, (DeepInfraBalanceSource, PublishedBalanceSource)):
            balances[source.line] = read_balance(source, stored_balances.get(source.line), now, secret, store.fetch)
            step_log(config.check_id, "read", run_id, balance=source.line, error=balances[source.line].error)
    document = Document(
        period=_period(now),
        as_of=now,
        check_id=config.check_id,
        run_id=run_id,
        providers=rows,
        balances=list(balances.values()),
    )
    if publish and not unread:
        try:
            store.save(document)
            step_log(config.check_id, "store", run_id, lines=len(rows))
        except Exception as exc:  # noqa: BLE001 - stated below, beside what the lines say
            unwritten = f"the document may not have been written: {_reason(exc)}"
    problem = unread or unwritten
    detail = problem or ("written" if publish else "readable; a dry run does not write it")
    pairs = list(zip(config.sources, rows, strict=True))
    lines = [state_line(source, row, now, comparable=not unread) for source, row in pairs]
    marked: list[Row] = []
    for source, row in pairs:
        updates: dict[str, object] = {}
        if row.last_read and passed(source, row, now):
            updates["reported_percent"] = row.last_read.percent
        if (warning := _daily_warning(source, row, now)) is not None:
            pending_day = row.daily_pending_day or warning[0]
            updates["daily_pending_day"] = None
            updates["daily_pending_usd"] = None
            if pending_day == row.day:
                updates["daily_reported"] = True
        marked.append(row.model_copy(update=updates) if updates else row)
    reported = document.model_copy(update={"providers": marked}) if marked != rows and not problem else None
    credits = [
        state_recorded(source, now)
        if isinstance(source, RecordedBalanceSource)
        else state_deepinfra(source, balances.get(source.line), now)
        for source in config.balances
    ]
    return [
        *lines,
        *credits,
        Measurement(
            key="document",
            state="unknown" if problem else "ok",
            detail=detail,
            observed_at=now,
            max_age=MAX_AGE,
            final_at=now,
        ),
    ], reported


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m nousergon_lib.spend.monitor",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--publish", action="store_true", help="write the document and the check; only the unit does")
    args = parser.parse_args(argv)
    publish: bool = args.publish
    try:
        config = SpendConfig.model_validate(safe_load_unique(args.config.read_text(encoding="utf-8")))
    except Exception as exc:  # noqa: BLE001 - a library's own message can quote the rejected value
        print(
            json.dumps(
                {
                    "step": "config",
                    "error": config_refusal(
                        exc,
                        SpendConfig,
                        DeepInfraSource,
                        DeepInfraBalanceSource,
                        PublishedBalanceSource,
                        RecordedBalanceSource,
                    ),
                }
            ),
            flush=True,
        )
        return 1
    now = datetime.now(timezone.utc)
    run_id = os.environ.get("INVOCATION_ID") or str(uuid4())

    mark_reported: Callable[[], None] | None = None

    def measured() -> list[Measurement]:
        nonlocal mark_reported
        # Not ``krepis.secrets.get_secret``: it prepends a fixed path and falls back to the environment.
        secret = partial(ssm_secret, region=resolve_region())
        store = DocumentStore(config)
        measurements, reported = measure(config, store, now, run_id, secret, publish=publish)
        mark_reported = partial(store.save, reported) if reported else None
        return measurements

    def published() -> None:
        if mark_reported is not None:
            mark_reported()
            step_log(config.check_id, "reported", run_id)

    return run_check(
        config.check_id,
        measured,
        label="Spend",
        expected=(
            *(f"line:{source.line}" for source in config.sources),
            *(f"balance:{source.line}" for source in config.balances),
            "document",
        ),
        bucket=config.checks_bucket,
        cadence_minutes=config.cadence_minutes,
        grace_minutes=config.grace_minutes,
        publish=publish,
        on_published=published,
    )


if __name__ == "__main__":
    sys.exit(main())
