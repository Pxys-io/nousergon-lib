"""Read each configured line's month-to-date spend, keep it in one document, and run it as one check.

``python -m nousergon_lib.spend.monitor --config FILE --publish`` runs once; a timer repeats it. Without
``--publish`` it reads and prints, and writes nothing. :mod:`nousergon_lib.run_check` derives the verdict,
publishes the record and sets the exit status. This module states:

* ``line:NAME``, each configured line. ``attention`` when this month's last good reading is past a
  threshold that no published record has reported yet. The document says how far reporting got, and
  that moves only after a record that is not ``error`` is stored, so a failure or a kill repeats a
  report and never loses it. After that the line is ``ok``: ``ok`` means "nothing new to act on", and the detail always gives the
  share of the budget spent. ``unknown`` when the stored document is unreadable, because then nothing
  can say what is new, and when the line was never read. A line that cannot be read now is stated from
  its last good reading, with that reading's own time, so ``run_check`` makes it unknown once that is
  older than ``max_unread_hours``.
* ``daily:NAME``, for a line with ``daily_alert_usd``. The first stored reading is the UTC day's
  baseline (zero on the first of the month). A failed read is unknown, independently of monthly
  thresholds. Crossings wait in the spend document until a complete check record reports them.
  The latest record is a receipt until the spend document acknowledges it. Conditional S3 writes
  prevent two runs from publishing against the same receipt version. Before writing the monthly
  document on days after the first, the monitor saves the day's first reading under
  daily/CHECK/DATE/LINE.json in the document prefix. A rerun can recover it if the monthly write fails.
* ``balance:NAME``, each configured prepaid credit: :mod:`nousergon_lib.spend.balance` says when it is
  ``attention``. Its readings are kept in the same document.
* ``document``. ``unknown`` when it could not be read or written. The figures are in the lines anyway.

The YAML config is :class:`nousergon_lib.spend.models.SpendConfig`. The caller needs read, write and list permission
on the prefix of the document. For daily warnings it also needs read access to the check's latest
record and list access to distinguish a missing record from a denied read. Do not delete the latest
record while a daily warning may still be pending. To add a new daily-enabled line to an existing
check, start it at a month boundary or introduce its row without the daily warning first; a missing
row in this month's document could be lost state. A monthly threshold passed after the month's
last run is not reported.

A figure below one read earlier in the month counts as unread. If the provider really corrected its bill, delete the
month's document and any affected daily baseline: every line then reports again each threshold that it is past.

While the check already fails, a service that sends a message only when the status changes says nothing about a new
threshold. Read the record.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Callable, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Literal, cast
from uuid import uuid4

from krepis.agent_slot.secret_files import ssm_secret
from krepis.aws_region import resolve_region

from nousergon_lib.config_refusal import config_refusal
from nousergon_lib.fleet_check_result import STATUS_ATTENTION, failure_location
from nousergon_lib.run_check import Measurement, run_check
from nousergon_lib.spend.balance import read_balance, state_deepinfra, state_recorded
from nousergon_lib.spend.meters import Secret, deepinfra
from nousergon_lib.spend.models import (
    BalanceRow,
    DailyRow,
    DailyWarning,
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
_DAILY_PREFIX = "daily:"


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


def _daily_key(line: str) -> str:
    return f"{_DAILY_PREFIX}{line}"


def _condition(days: Sequence[date]) -> str:
    return "daily_spend:" + ",".join(day.isoformat() for day in days)


def _receipts(record: dict[str, object] | None) -> dict[str, set[date]]:
    if record is None or record["status"] != STATUS_ATTENTION:
        return {}
    findings = record.get("findings")
    if not isinstance(findings, list) or not findings:
        raise SpendError("the attention record has no findings")
    receipts: dict[str, set[date]] = {}
    for item in cast("list[object]", findings):
        if not isinstance(item, dict):
            raise SpendError("the check finding is not an object")
        finding = cast("dict[str, object]", item)
        key = finding.get("key")
        detail = finding.get("detail")
        if not isinstance(key, str) or not isinstance(detail, str) or not detail:
            raise SpendError("the check finding is incomplete")
        if not key.startswith(_DAILY_PREFIX):
            continue
        condition = finding.get("condition")
        if not isinstance(condition, str) or key in receipts:
            raise SpendError("the daily warning receipt is incomplete or duplicated")
        days = [date.fromisoformat(day) for day in condition.partition(":")[2].split(",")]
        if condition != _condition(sorted(set(days))):
            raise SpendError("the daily warning receipt is invalid")
        receipts[key] = set(days)
    if receipts:
        ran, valid = record.get("ran_at"), record.get("valid_until")
        cadence = record.get("cadence_minutes")
        if (
            not isinstance(ran, str)
            or not isinstance(valid, str)
            or type(cadence) is not int
            or cadence <= 0
            or not isinstance(record.get("summary"), str)
        ):
            raise SpendError("the check receipt is incomplete")
        ran_at, valid_until = datetime.fromisoformat(ran), datetime.fromisoformat(valid)
        if (
            ran_at.utcoffset() is None or valid_until.utcoffset() is None or valid_until <= ran_at
            or any(day > ran_at.astimezone(timezone.utc).date() for days in receipts.values() for day in days)
        ):
            raise SpendError("the check receipt has inconsistent times")
    return receipts


def _acknowledge(row: DailyRow, received: set[date]) -> DailyRow:
    return row.model_copy(update={
        "daily_reported": row.daily_reported or row.day in received,
        "daily_pending": [warning for warning in row.daily_pending if warning.day not in received],
    })


def _daily_row(
    source: DeepInfraSource, row: Row, before: Row | None, now: datetime, received: set[date],
    store: DocumentStore, *, publish: bool,
) -> tuple[DailyRow | Row, float | None]:
    previous = _acknowledge(before, received) if isinstance(before, DailyRow) else None
    pending = previous.daily_pending if previous else []
    if row.last_read is None or row.mtd_cost_usd is None:
        if previous is None:
            return row, None
        return DailyRow(
            **row.model_dump(), day=previous.day, day_start_mtd_usd=previous.day_start_mtd_usd,
            daily_reported=previous.daily_reported, daily_pending=pending,
        ), None
    day = now.date()
    same_day = previous is not None and previous.day == day
    if previous and same_day:
        start = previous.day_start_mtd_usd
    elif day.day == 1:
        start = 0.0
    else:
        start = store.day_start(source.line, row.last_read, publish=publish)
    reported = day in received or (previous is not None and same_day and previous.daily_reported)
    daily = DailyRow(
        **row.model_dump(), day=day, day_start_mtd_usd=start, daily_reported=reported, daily_pending=pending,
    )
    spent = daily.daily_spend
    threshold = source.daily_alert_usd
    if threshold is not None and not reported and not any(warning.day == day for warning in pending):
        if spent >= Decimal(str(threshold)):
            daily = daily.model_copy(update={
                "daily_pending": [*pending, DailyWarning(day=day, spent_usd=float(spent), threshold_usd=threshold)],
            })
    return daily, float(spent)


def _state_daily(
    source: DeepInfraSource, row: Row, spent: float | None, now: datetime, *, comparable: bool,
) -> Measurement:
    state: Literal["ok", "attention", "unknown"] = "unknown"
    detail, condition = "today's spend is unknown", None
    if comparable and spent is not None:
        state, detail = "ok", f"${spent:,.2f} spent today (UTC)"
        if isinstance(row, DailyRow) and row.daily_pending:
            state = "attention"
            detail = "; ".join(
                f"${warning.spent_usd:,.2f} spent {'today' if warning.day == now.date() else warning.day.isoformat()} "
                f"(UTC), over the ${warning.threshold_usd:,.2f} daily warning" for warning in row.daily_pending
            )
            condition = _condition([warning.day for warning in row.daily_pending])
    return Measurement(
        key=_daily_key(source.line), state=state, detail=f"{source.label}: {detail}", observed_at=now,
        max_age=timedelta(hours=source.max_unread_hours), final_at=now, value=spent if comparable else None,
        condition=condition, pages=True, complete_only=True,
    )


def read_line(source: DeepInfraSource, before: Row | None, now: datetime, secret: Secret) -> Row:
    """This run's row. ``before`` is the stored one; how far it was reported counts only in its own month."""
    cost, error, last, reported = None, None, before and before.last_read, 0.0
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
    )


def state_line(source: DeepInfraSource, row: Row, now: datetime, *, comparable: bool) -> Measurement:
    """What one line says. ``comparable`` is false when what was stored before could not be read."""
    last = row.last_read
    state: Literal["ok", "attention", "unknown"] = "ok"
    if last is None:
        state, detail = "unknown", f"no good reading ({row.error}). Fix the line's API key or meter"
    else:
        detail = f"${last.mtd_cost_usd:,.2f} of ${last.budget_usd:,.2f}, {last.percent:.0f}% of the month's budget"
        if row.status == "error":
            detail = f"not read ({row.error}); at {last.at:%Y-%m-%d %H:%M} UTC it was {detail}"
        if not comparable:
            state, detail = "unknown", f"{detail}; the last reading is unreadable, so this cannot say what is new"
        elif crossed := passed(source, row, now):
            state = "attention"
            detail += (
                f". It passed {', '.join(f'{percent:g}%' for percent in crossed)}: "
                "slow or stop its callers, or raise its budget"
            )
        elif source.daily_alert_usd is not None and row.status == "error":
            state = "unknown"
    at = last.at if last else now
    return Measurement(
        key=f"line:{source.line}",
        state=state,
        detail=f"{source.label}: {detail}",
        observed_at=at,
        max_age=timedelta(hours=source.max_unread_hours),
        final_at=at,
        pages=True,
    )


def measure(
    config: SpendConfig, store: DocumentStore, now: datetime, run_id: str, secret: Secret, *, publish: bool
) -> tuple[list[Measurement], Document | None]:
    """Read every line, write the document, then state each line and the document. ``now`` is taken
    before any read, so no figure is given a newer time than it has. Also returns the document to store
    once the check's record is published, if a line passed a threshold: the same one, marked as reported."""
    now = now.astimezone(timezone.utc)
    stored: Document | None = None
    unread = unwritten = ""
    daily_enabled = [source for source in config.sources if source.daily_alert_usd is not None]
    # Until state is loaded we do not know whether replacing latest would erase a receipt.
    store.check_condition = None
    try:
        stored = store.load(now)
    except Exception as exc:  # noqa: BLE001 - stated below, beside what the lines say
        unread = f"the stored document could not be read. It is left as it is until someone repairs or deletes it: {_reason(exc)}"
    before = {row.key: row for row in stored.providers} if stored else {}
    receipts: dict[str, set[date]] = {}
    acknowledged_condition: dict[str, str] | None = None
    if daily_enabled or any(isinstance(row, DailyRow) for row in before.values()):
        try:
            record = store.read_check()
            acknowledged_condition, store.check_condition = store.check_condition, None
            receipts = _receipts(record)
            if not receipts:
                store.check_condition = acknowledged_condition
            if stored and stored.as_of > now:
                raise SpendError("the stored document is newer than this run")
            if stored and stored.period == _period(now) and any(source.line not in before for source in daily_enabled):
                raise SpendError("a daily-enabled line is missing from this month's document")
        except Exception as exc:  # noqa: BLE001 - do not overwrite state when its receipt cannot be read
            unread = unread or f"daily state cannot be reconciled: {failure_location(exc)}"
    else:
        store.check_condition = {}
    comparable = not unread
    rows: list[Row | DailyRow] = []
    daily: list[tuple[DeepInfraSource, Row, float | None]] = []
    for source in config.sources:
        prior = before.get(source.line)
        row = read_line(source, prior, now, secret)
        spent = None
        if comparable and (source.daily_alert_usd is not None or isinstance(prior, DailyRow)):
            try:
                row, spent = _daily_row(
                    source, row, prior, now, receipts.get(_daily_key(source.line), set()), store, publish=publish,
                )
            except Exception as exc:  # noqa: BLE001 - do not replace a missing or inconsistent baseline
                unread = f"the first daily reading cannot be established: {failure_location(exc)}"
        if source.daily_alert_usd is not None:
            daily.append((source, row, spent))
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
            if receipts:
                # Only now is it safe to replace the receipt: its acknowledgments are durable.
                store.check_condition = acknowledged_condition
            step_log(config.check_id, "store", run_id, lines=len(rows))
        except Exception as exc:  # noqa: BLE001 - stated below, beside what the lines say
            unwritten = f"the document may not have been written: {_reason(exc)}"
    problem = unread or unwritten
    detail = problem or ("written" if publish else "readable; a dry run does not write it")
    pairs = list(zip(config.sources, rows, strict=True))
    lines = [state_line(source, row, now, comparable=not unread) for source, row in pairs]
    marked: list[Row | DailyRow] = []
    for source, row in pairs:
        if row.last_read and passed(source, row, now):
            row = row.model_copy(update={"reported_percent": row.last_read.percent})
        if isinstance(row, DailyRow) and row.status == "ok" and source.daily_alert_usd is not None:
            row = _acknowledge(row, {warning.day for warning in row.daily_pending})
        marked.append(row)
    reported = document.model_copy(update={"providers": marked}) if marked != rows and not problem else None
    credits = [
        state_recorded(source, now)
        if isinstance(source, RecordedBalanceSource)
        else state_deepinfra(source, balances.get(source.line), now)
        for source in config.balances
    ]
    return [
        *lines,
        *(_state_daily(source, row, spent, now, comparable=not problem) for source, row, spent in daily),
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
    store: DocumentStore | None = None

    def measured() -> list[Measurement]:
        nonlocal mark_reported, store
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

    def publish_condition() -> dict[str, str]:
        if store is None or store.check_condition is None:
            raise SpendError("the last check's version is not known")
        return store.check_condition

    return run_check(
        config.check_id,
        measured,
        label="Spend",
        expected=(
            *(f"line:{source.line}" for source in config.sources),
            *(_daily_key(source.line) for source in config.sources if source.daily_alert_usd is not None),
            *(f"balance:{source.line}" for source in config.balances),
            "document",
        ),
        bucket=config.checks_bucket,
        cadence_minutes=config.cadence_minutes,
        grace_minutes=config.grace_minutes,
        publish=publish,
        on_published=published,
        publish_condition=publish_condition,
    )


if __name__ == "__main__":
    sys.exit(main())
