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
* ``balance:NAME``, each configured prepaid credit: :mod:`nousergon_lib.spend.balance` says when it is
  ``attention``. Its readings are kept in the same document.
* ``document``. ``unknown`` when it could not be read or written. The figures are in the lines anyway.

The YAML config is :class:`nousergon_lib.spend.models.SpendConfig`. The caller needs read, write and list permission
on the prefix of the document. Measured balances also need read and list access to the check record.
A threshold passed after the month's last run is not reported.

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
from functools import partial
from pathlib import Path
from typing import Literal
from uuid import uuid4

from krepis.agent_slot.secret_files import ssm_secret
from krepis.aws_region import resolve_region
from pydantic import AwareDatetime, BaseModel

from nousergon_lib.config_refusal import config_refusal
from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.run_check import Measurement, derive, run_check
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


class _Finding(BaseModel):
    key: str


class _Latest(BaseModel):
    status: Literal["ok", "attention", "error"]
    ran_at: AwareDatetime
    findings: list[_Finding]


def _recover_pages(store: DocumentStore, rows: list[BalanceRow]) -> list[BalanceRow]:
    """A successful publish can outlive its marker write. Keep its evidence until the next save."""
    data = store.latest()
    if data is None or not any(row.low_pending_at for row in rows):
        return rows
    record = _Latest.model_validate_json(data)
    if record.status != "attention":
        return rows
    keys = {finding.key for finding in record.findings}
    return [
        row.paged()
        if row.low_pending_at and record.ran_at >= row.low_pending_at and f"balance:{row.key}" in keys
        else row
        for row in rows
    ]


def measure(
    config: SpendConfig, store: DocumentStore, now: datetime, run_id: str, secret: Secret, *, publish: bool
) -> tuple[list[Measurement], Document | None]:
    """Read every line, write the document, then state each line and the document. ``now`` is taken
    before any read, so no figure is given a newer time than it has. Also returns the document to store
    once the check's record is published, if a line passed a threshold or a low spell has paged: the
    same one, marked as reported."""
    stored: Document | None = None
    unread = unwritten = ""
    previous: list[BalanceRow] = []
    try:
        stored = store.load(now)
        if config.measures_credit:
            if stored and stored.as_of > now:
                raise SpendError("a newer run has already stored its readings")
            previous = _recover_pages(store, stored.balances if stored else [])
    except Exception as exc:  # noqa: BLE001 - stated below, beside what the lines say
        unread = f"the document or previous check could not be read. Both are left as they are: {_reason(exc)}"
    before = {row.key: row for row in stored.providers} if stored else {}
    rows: list[Row] = []
    for source in config.sources:
        row = read_line(source, before.get(source.line), now, secret)
        rows.append(row)
        step_log(config.check_id, "read", run_id, line=row.key, mtd_cost_usd=row.mtd_cost_usd, error=row.error)
    stored_balances = {row.key: row for row in previous}
    balances: list[BalanceRow] = []
    marked_balances: list[BalanceRow] = []
    credits: list[Measurement] = []
    for source in config.balances:
        if isinstance(source, RecordedBalanceSource):
            credits.append(state_recorded(source, now))
            continue
        row = read_balance(source, stored_balances.get(source.line), now, secret, store.fetch)
        step_log(config.check_id, "read", run_id, balance=source.line, error=row.error)
        credit = state_deepinfra(source, row, now, fetch=store.fetch, list_keys=store.list_keys)
        credits.append(credit)
        # A fresh recovery ends the spell even if another line prevents publication.
        # Keep the first attempt's time across competing runs until one of them publishes.
        if derive([credit], (credit.key,), now, now)[0] == "ok":
            row = row.model_copy(update={"low_paged": False, "low_pending_at": None})
        if credit.pages and not row.low_paged and row.low_pending_at is None:
            row = row.model_copy(update={"low_pending_at": now})
        balances.append(row)
        marked_balances.append(row.paged() if credit.pages else row)
    document = Document(
        period=_period(now),
        as_of=now,
        check_id=config.check_id,
        run_id=run_id,
        providers=rows,
        balances=balances,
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
    marked = [
        row.model_copy(update={"reported_percent": row.last_read.percent})
        if row.last_read and passed(source, row, now)
        else row
        for source, row in pairs
    ]
    changed = marked != rows or marked_balances != document.balances
    reported = (
        document.model_copy(update={"providers": marked, "balances": marked_balances})
        if changed and not problem
        else None
    )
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
    ready: DocumentStore | None = None

    def previous_etag() -> str | None:
        # An unreadable record or a failed document save must not erase evidence of a page.
        if ready is None:
            raise SpendError("the document was not saved")
        return ready.previous_etag

    def measured() -> list[Measurement]:
        nonlocal mark_reported, ready
        # Not ``krepis.secrets.get_secret``: it prepends a fixed path and falls back to the environment.
        secret = partial(ssm_secret, region=resolve_region())
        store = DocumentStore(config)
        measurements, reported = measure(config, store, now, run_id, secret, publish=publish)
        if any(item.key == "document" and item.state == "ok" for item in measurements):
            ready = store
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
        previous_etag=previous_etag if config.measures_credit else None,
    )


if __name__ == "__main__":
    sys.exit(main())
