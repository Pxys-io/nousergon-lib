"""Keep daily figures per model in Postgres: what was tried and merged, what it cost, and what it would cost by API.

A page shows them for a day, a week, a month or all time, so they are stored as sums and counts only, one row per
source, date, caller, model, role, complexity, kind and repository. A page sums first and divides after.

The settings (``--config``, class :class:`Settings`) name the sources, each read from the check's bucket:

- ``shipru_record``: a check record whose ``days`` list holds Shipru's rows (``shipru metrics --json``). Every run of
  Shipru lists every day of its ledger, so a fact learned late corrects its own day.
- ``router_export``: the model router's newest spend export under a prefix (``router-spend-*.json.gz``). Its
  successful calls are summed per date, caller (``consumer``) and model, with role, complexity, kind and repository
  ``(none)``. Callers that have their own source are left out (``own_source_callers``), so no call is counted twice.
- ``praxis_history``: the old engine's history, one line per issue. A ``drafted`` event is an attempt of its family
  on its day; a ``landed`` event is a merge on its day, credited to the family of the last ``drafted`` before it.
  The repository is the line's ``repo``.

What is added to each row, from the settings and never from code:

- ``payment``: ``plan`` when the model starts with one of the ``plans``, else ``api``.
- ``paid_usd``: for ``api``, the source's own cost. For ``plan``, the plan's price for that day (its monthly price
  over the days of the month) times the row's share of that plan's tokens on that day, across all sources. So it is
  worked out again for a whole date each time any source loads that date.
- ``api_usd``: the same tokens at the model's list price in force on that day (``api_prices``, longest prefix of the
  model's name). Null when the model has no price or its tokens are unknown, never 0. A ``tokens_cached`` that is
  unknown counts as 0 here, so the figure is the most it could be.

Each source loads in one transaction with the others: its rows of every date it lists replace the stored ones, so a
row the source no longer lists goes. A date the table has that the source lists not at all is kept, never deleted,
and named in the record, so a damaged record can't wipe the history.

The record has a key ``load``, ``ok`` when every source was read and stored and ``unknown`` when one could not be
(nothing is written then); a key ``kept``, ``attention`` when a source no longer lists a date it listed before; and
a key ``missing_<source>`` for each daily source. That one names each date from the
source's first stored date to yesterday that the source does not list now, and is ``attention`` when there is one.

Dates are calendar days in ``zone`` (Shipru uses the machine's local day; set the same zone). A null in a sum means
unknown; a figure with nothing to count is 0.

``python -m nousergon_lib.work_days --help`` lists the arguments. Without ``--publish`` the rows are printed and
nothing is read from or written to the database. Needs the ``[postgres]`` extra.
"""

from __future__ import annotations

import argparse
import calendar
import gzip
import importlib
import json
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from fnmatch import fnmatch
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Literal, Protocol, TypeVar, cast
from uuid import uuid4
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, StringConstraints, ValidationError, model_validator

from nousergon_lib.pg_schema import create_schema, transaction
from nousergon_lib.required_env import required_env
from nousergon_lib.run_check import Measurement, run_check
from nousergon_lib.step_log import step_log
from nousergon_lib.yaml_strict import UnreadableError, load_private

if TYPE_CHECKING:
    from psycopg2.extensions import cursor as Cursor  # noqa: N812

NONE = "(none)"
KEY = ("source", "date", "caller", "model", "role", "complexity", "kind", "repository")
#: Sums and counts. A null is unknown and stays null in a sum over days that are all null.
COUNTS = (
    "attempts", "merged", "withdrawn", "stopped", "first_review_passed", "redone", "retries_ours", "repaired_7d",
    "sessions", "unknown_cost_sessions", "tokens_in", "tokens_cached", "tokens_out", "cost_microusd",
    "seconds", "seconds_count", "landed_under_1h", "landed_1_4h", "landed_4_24h", "landed_over_24h",
    "lines_added", "lines_removed", "aged_count", "aged_kept_lines", "aged_added_lines",
    "verdicts_pass", "verdicts_fail", "findings",
)
MAX_AGE = timedelta(hours=2)
#: The router's export files; the newest one written is read.
EXPORT = "router-spend-*.json.gz"
MILLION = Decimal(1_000_000)
_NAME = r"^[a-z_][a-z0-9_]*$"

TABLE = """CREATE TABLE IF NOT EXISTS {schema}.work_day (
    source text NOT NULL, date date NOT NULL, caller text NOT NULL, model text NOT NULL, role text NOT NULL,
    complexity text NOT NULL, kind text NOT NULL, repository text NOT NULL,
    {counts},
    payment text NOT NULL, plan text NOT NULL, plan_day_usd numeric, paid_usd numeric, api_usd numeric,
    api_unpriced_sessions bigint,
    loaded_at timestamptz NOT NULL,
    PRIMARY KEY (source, date, caller, model, role, complexity, kind, repository)
);
COMMENT ON TABLE {schema}.work_day IS 'Daily figures per model, sums and counts only (nousergon_lib.work_days). date is
the calendar day in the loader''s zone: an attempt counts on the day it ended, a review on the day it ran, a merge on
the day of the merge, and so does everything learned about that merge later. A null is unknown, never 0. paid_usd is
what was paid (a plan: its day''s price split by token share across all sources); api_usd is the same tokens at list
price. (none) stands for an unknown key.'"""

VIEW = """CREATE OR REPLACE VIEW {schema}.work_period AS SELECT
    source, date, date_trunc('week', date)::date AS week, date_trunc('month', date)::date AS month, 'all'::text AS all_time,
    caller, model, role, complexity, kind, repository, payment, plan,
    {counts}, paid_usd, api_usd,
    CASE WHEN paid_usd IS NULL THEN coalesce(sessions, 0) WHEN payment = 'api' THEN coalesce(unknown_cost_sessions, 0)
         ELSE 0 END AS sessions_without_paid_usd,
    CASE WHEN api_usd IS NULL THEN coalesce(sessions, 0) ELSE coalesce(api_unpriced_sessions, 0) END
        AS sessions_without_api_usd
FROM {schema}.work_day"""

#: A plan's price for a day, split by each row's share of that plan's tokens on that day, across all sources. A row
#: with any token count unknown makes every share of its plan and date unknown, unless it shows no use at all: no
#: tokens and no sessions (the old engine's history). Such a row takes no share and stays unknown. The day's price is the
#: same for every row of a plan and date: ``store`` sets it from the settings before this runs.
PLAN_SHARE = """WITH t AS (
    SELECT source, date, caller, model, role, complexity, kind, repository,
           tokens_in + tokens_out AS tokens,
           sum(tokens_in + tokens_out) OVER (PARTITION BY date, plan) AS plan_tokens,
           bool_or((tokens_in IS NULL OR tokens_out IS NULL)
                   AND NOT (tokens_in IS NULL AND tokens_out IS NULL AND coalesce(sessions, 0) = 0))
               OVER (PARTITION BY date, plan) AS unknown_tokens
    FROM {schema}.work_day WHERE payment = 'plan' AND date = ANY(%s))
UPDATE {schema}.work_day w
SET paid_usd = CASE WHEN t.tokens IS NOT NULL AND NOT t.unknown_tokens AND t.plan_tokens > 0
                    THEN w.plan_day_usd * t.tokens / t.plan_tokens END
FROM t WHERE (w.source, w.date, w.caller, w.model, w.role, w.complexity, w.kind, w.repository)
           = (t.source, t.date, t.caller, t.model, t.role, t.complexity, t.kind, t.repository)"""


COLUMNS = (*KEY, *COUNTS, "payment", "plan", "plan_day_usd", "paid_usd", "api_usd", "api_unpriced_sessions",
           "loaded_at")
_PLACES = ", ".join(["%s"] * len(COLUMNS))
INSERT = f"INSERT INTO {{schema}}.work_day ({', '.join(COLUMNS)}) VALUES ({_PLACES})"  # noqa: S608 - the module's own names
DELETE = "DELETE FROM {schema}.work_day WHERE source = %s AND date = ANY(%s)"
KEPT = "SELECT DISTINCT date FROM {schema}.work_day WHERE source = %s AND NOT date = ANY(%s) ORDER BY date"
#: Each date from the source's first stored date to yesterday that the source does not list now. A date kept from an
#: earlier run is still missing from the source.
MISSING = """SELECT d::date FROM generate_series(
    (SELECT min(date) FROM {schema}.work_source_date WHERE source = %s), %s::date, interval '1 day') d
WHERE NOT d::date = ANY(%s) ORDER BY 1"""
MODELS = "SELECT DISTINCT model, date FROM {schema}.work_day WHERE date = ANY(%s)"
#: The router's rows, on the dates it lists now, of a named caller that another source has rows for, kept rows
#: included: that caller's calls are counted there, as in ``measure``. A date the router no longer lists keeps its rows.
COUNTED_ELSEWHERE = """DELETE FROM {schema}.work_day r WHERE r.source = %s AND r.date = ANY(%s) AND r.caller <> '(none)'
    AND EXISTS (SELECT 1 FROM {schema}.work_day o WHERE NOT o.source = ANY(%s) AND o.caller = r.caller)"""
#: Every date a source has covered, rows or not, so the missing range keeps its start when a source drops a date.
COVERED = """CREATE TABLE IF NOT EXISTS {schema}.work_source_date (
    source text NOT NULL, date date NOT NULL, PRIMARY KEY (source, date))"""
COVER = "INSERT INTO {schema}.work_source_date (source, date) SELECT %s, unnest(%s::date[]) ON CONFLICT DO NOTHING"
#: A row's payment as the settings now give it. One that is paid by API is paid its own cost.
PAYMENT = """UPDATE {schema}.work_day SET payment = %(payment)s, plan = %(plan)s,
    plan_day_usd = CASE WHEN %(payment)s = 'api' THEN NULL ELSE plan_day_usd END,
    paid_usd = CASE WHEN %(payment)s = 'api' THEN cost_microusd / 1000000.0 ELSE paid_usd END
WHERE model = %(model)s AND date = ANY(%(dates)s) AND (payment, plan) IS DISTINCT FROM (%(payment)s, %(plan)s)"""
#: The day's price of one plan, the same for every row of it on that date.
PLAN_PRICE = "UPDATE {schema}.work_day SET plan_day_usd = %s WHERE payment = 'plan' AND plan = %s AND date = %s"


class ApiPrice(BaseModel):
    """List price in dollars per million tokens, in force from ``from``."""

    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    starts: date = Field(alias="from")
    input: Decimal = Field(ge=0)
    cached: Decimal = Field(ge=0)
    output: Decimal = Field(ge=0)


class PlanPrice(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", populate_by_name=True)

    starts: date = Field(alias="from")
    usd_per_month: Decimal = Field(ge=0)


class Plan(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    name: Annotated[str, StringConstraints(min_length=1)]
    prices: tuple[PlanPrice, ...] = Field(min_length=1)


class Source(BaseModel):
    """One place figures come from. ``key`` is an S3 key, or a prefix ending in ``/`` for ``router_export``."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: Annotated[str, StringConstraints(pattern=_NAME)]
    kind: Literal["shipru_record", "router_export", "praxis_history"]
    key: Annotated[str, StringConstraints(min_length=1)]
    #: The caller of every row, for a source that does not name one (``shipru``, ``praxis``).
    caller: str | None = None
    #: A source that should have a row every day. Each day without one is a finding.
    daily: bool = True


class Settings(BaseModel):
    """The file named by ``--config``."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    schema_name: Annotated[str, StringConstraints(pattern=_NAME)] = Field(default="console", alias="schema")
    zone: str = "America/Los_Angeles"
    sources: tuple[Source, ...] = Field(min_length=1)
    #: Callers with a source of their own, left out of the router's rows.
    own_source_callers: frozenset[str] = frozenset()
    #: Per model-name prefix, its list prices.
    api_prices: Mapping[str, tuple[ApiPrice, ...]] = Field(default_factory=dict)
    #: Per model-name prefix, the plan it is paid by. Prefixes that name the same plan give it the same prices.
    plans: Mapping[str, Plan] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _one_meaning_per_name(self) -> Settings:
        names = [source.name for source in self.sources]
        if len(set(names)) != len(names):
            raise ValueError("two sources have one name")
        by_name: dict[str, Plan] = {}
        for plan in self.plans.values():
            if by_name.setdefault(plan.name, plan) != plan:
                raise ValueError("one plan name with two lists of prices")
        return self


class DayRow(BaseModel):
    """One row as a source gives it. An unknown extra field is ignored; a negative count is refused."""

    model_config = ConfigDict(frozen=True, extra="ignore", strict=False)

    date: date
    caller: str | None = None
    model: str | None = None
    role: str | None = None
    complexity: str | None = None
    kind: str | None = None
    repository: str | None = None
    attempts: NonNegativeInt | None = None
    merged: NonNegativeInt | None = None
    withdrawn: NonNegativeInt | None = None
    stopped: NonNegativeInt | None = None
    first_review_passed: NonNegativeInt | None = None
    redone: NonNegativeInt | None = None
    retries_ours: NonNegativeInt | None = None
    repaired_7d: NonNegativeInt | None = None
    sessions: NonNegativeInt | None = None
    unknown_cost_sessions: NonNegativeInt | None = None
    tokens_in: NonNegativeInt | None = None
    tokens_cached: NonNegativeInt | None = None
    #: Not stored. For the router: the calls that report their input and output tokens, and those tokens. They are
    #: priced by API when the row's own token sums are unknown, and the other calls are counted as unpriced.
    priced_sessions: NonNegativeInt | None = None
    priced_tokens_in: NonNegativeInt | None = None
    priced_tokens_cached: NonNegativeInt | None = None
    priced_tokens_out: NonNegativeInt | None = None
    tokens_out: NonNegativeInt | None = None
    cost_microusd: NonNegativeInt | None = None
    seconds: NonNegativeInt | None = None
    seconds_count: NonNegativeInt | None = None
    landed_under_1h: NonNegativeInt | None = None
    landed_1_4h: NonNegativeInt | None = None
    landed_4_24h: NonNegativeInt | None = None
    landed_over_24h: NonNegativeInt | None = None
    lines_added: NonNegativeInt | None = None
    lines_removed: NonNegativeInt | None = None
    aged_count: NonNegativeInt | None = None
    aged_kept_lines: NonNegativeInt | None = None
    aged_added_lines: NonNegativeInt | None = None
    verdicts_pass: NonNegativeInt | None = None
    verdicts_fail: NonNegativeInt | None = None
    findings: NonNegativeInt | None = None


@dataclass(frozen=True)
class Row:
    """A row ready to store."""

    key: tuple[str, date, str, str, str, str, str, str]
    counts: Mapping[str, int | None]
    payment: Literal["api", "plan"]
    plan: str
    plan_day_usd: Decimal | None
    paid_usd: Decimal | None
    api_usd: Decimal | None
    #: Sessions that ``api_usd`` leaves out because their tokens are unknown.
    api_unpriced_sessions: int | None = None

    def as_dict(self) -> dict[str, object]:
        return {**dict(zip(KEY, self.key, strict=True)), **self.counts, "payment": self.payment, "plan": self.plan,
                "plan_day_usd": self.plan_day_usd, "paid_usd": self.paid_usd, "api_usd": self.api_usd,
                "api_unpriced_sessions": self.api_unpriced_sessions}


class RefusedError(ValueError):
    """A source's input that is not stored. The message is the check's own text, never the input's."""


_T = TypeVar("_T")
_P = TypeVar("_P", ApiPrice, PlanPrice)


def _longest_prefix(table: Mapping[str, _T], model: str) -> _T | None:
    found = [prefix for prefix in table if model.lower().startswith(prefix.lower())]
    return table[max(found, key=len)] if found else None


def _in_force(prices: Iterable[_P], day: date) -> _P | None:
    started = [price for price in prices if price.starts <= day]
    return max(started, key=lambda price: price.starts) if started else None


def api_usd(settings: Settings, model: str, day: date, counts: Mapping[str, int | None]) -> Decimal | None:
    """The tokens at the list price in force on ``day``; None when there is no price or the tokens are unknown."""
    # The longest prefix that has a price on that day, so a price added later for a narrower prefix leaves past days.
    in_force = {prefix: price for prefix, prices in settings.api_prices.items()
                if (price := _in_force(prices, day)) is not None}
    price = _longest_prefix(in_force, model)
    tokens_in, tokens_out = counts.get("tokens_in"), counts.get("tokens_out")
    if price is None or tokens_in is None or tokens_out is None:
        return None
    # Unknown cached tokens are priced as uncached, so the figure is the most it could be.
    cached = min(counts.get("tokens_cached") or 0, tokens_in)
    return ((tokens_in - cached) * price.input + cached * price.cached + tokens_out * price.output) / MILLION


def plan_for(settings: Settings, model: str, day: date) -> Plan | None:
    """The plan of the longest prefix that has a price on ``day``: a plan that starts later changes no earlier day."""
    if model == NONE:
        return None
    return _longest_prefix({prefix: plan for prefix, plan in settings.plans.items()
                            if _in_force(plan.prices, day) is not None}, model)


def plan_day_usd(plan: Plan, day: date) -> Decimal | None:
    price = _in_force(plan.prices, day)
    return None if price is None else price.usd_per_month / calendar.monthrange(day.year, day.month)[1]


def priced(settings: Settings, source: Source, rows: Iterable[DayRow], today: date) -> list[Row]:
    """The rows of one source with their key, payment and prices. Refuses a future date and a repeated key."""
    out: dict[tuple[str, date, str, str, str, str, str, str], Row] = {}
    for given in rows:
        if given.date > today:
            raise RefusedError(f"{source.name}: a date after today")
        model = given.model or NONE
        key = (source.name, given.date, given.caller or source.caller or NONE, model, given.role or NONE,
               given.complexity or NONE, given.kind or NONE, given.repository or NONE)
        if key in out:
            raise RefusedError(f"{source.name}: one key twice, on {given.date.isoformat()}")
        counts = {name: cast("int | None", getattr(given, name)) for name in COUNTS}
        plan = plan_for(settings, model, given.date)
        cost = counts["cost_microusd"]
        priced_api, unpriced = _api(settings, model, given, counts)
        out[key] = Row(
            key=key, counts=counts, payment="plan" if plan else "api", plan=plan.name if plan else NONE,
            plan_day_usd=plan_day_usd(plan, given.date) if plan else None,
            # A plan's share is worked out in the database, across all sources of the date.
            paid_usd=None if plan or cost is None else Decimal(cost) / MILLION,
            api_usd=priced_api, api_unpriced_sessions=unpriced)
    return list(out.values())


def _api(settings: Settings, model: str, given: DayRow, counts: Mapping[str, int | None]) -> tuple[Decimal | None, int | None]:
    """``api_usd`` and the sessions it leaves out.

    A router row prices the calls that report their input and output tokens, with the cached tokens they report, and
    counts the other calls as left out. Any other row is priced from its own sums, or not at all.
    """
    if not given.model:
        return None, given.sessions
    if given.priced_sessions is None:
        priced = api_usd(settings, model, given.date, counts)
        return priced, 0 if priced is not None else given.sessions
    some = api_usd(settings, model, given.date, {"tokens_in": given.priced_tokens_in,
                                                 "tokens_cached": given.priced_tokens_cached,
                                                 "tokens_out": given.priced_tokens_out}) if given.priced_sessions else None
    if some is None:
        return None, given.sessions
    return some, (given.sessions or 0) - given.priced_sessions


def _day(at: object, zone: ZoneInfo) -> date:
    if not isinstance(at, str):
        raise RefusedError("a time that is not text")
    try:
        moment = datetime.fromisoformat(at)
    except ValueError:
        raise RefusedError("a time that is not ISO 8601") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(zone).date()


def shipru_rows(document: object) -> list[DayRow]:
    days = cast("Mapping[str, object]", document).get("days") if isinstance(document, dict) else None
    if not isinstance(days, list):
        raise RefusedError("the record has no list days")
    try:
        # The router's own fields are not Shipru's to give.
        return [DayRow.model_validate({key: value for key, value in cast("Mapping[str, object]", row).items()
                                       if not key.startswith("priced_")} if isinstance(row, dict) else row)
                for row in cast("list[object]", days)]
    except ValidationError as exc:
        places = "; ".join(f"{'.'.join(map(str, error['loc']))}: {error['type']}" for error in exc.errors()[:3])
        raise RefusedError(f"a row that is not valid ({places})") from None


def router_rows(document: object, zone: ZoneInfo, left_out: frozenset[str]) -> list[DayRow]:
    """Successful calls summed per date, caller and model. A sum with an unknown part is unknown."""
    records = cast("Mapping[str, object]", document).get("spend_records") if isinstance(document, dict) else None
    if not isinstance(records, list):
        raise RefusedError("the export has no list spend_records")
    sums: dict[tuple[date, str, str], dict[str, int | None]] = {}
    spent: dict[tuple[date, str, str], Decimal] = {}
    for item in cast("list[object]", records):
        if not isinstance(item, dict):
            raise RefusedError("a spend record that is not an object")
        record = cast("Mapping[str, object]", item)
        consumer = record.get("consumer")
        caller = consumer if isinstance(consumer, str) and consumer else NONE
        if record.get("status") != "success" or caller in left_out:
            continue
        model = record.get("model_served")
        key = (_day(record.get("started_at"), zone), caller, model if isinstance(model, str) and model else NONE)
        row = sums.setdefault(key, {"sessions": 0, "unknown_cost_sessions": 0, "tokens_in": 0, "tokens_cached": 0,
                                    "tokens_out": 0, "cost_microusd": None, "priced_sessions": 0,
                                    "priced_tokens_in": 0, "priced_tokens_cached": 0, "priced_tokens_out": 0})
        row["sessions"] = cast("int", row["sessions"]) + 1
        tokens = {name: _count(record.get(given), given) for name, given in (
            ("tokens_in", "tokens_prompt"), ("tokens_cached", "tokens_cached"), ("tokens_out", "tokens_completion"))}
        for name, value in tokens.items():
            total = row[name]
            row[name] = None if value is None or total is None else total + value
        if tokens["tokens_in"] is not None and tokens["tokens_out"] is not None:
            row["priced_sessions"] = cast("int", row["priced_sessions"]) + 1
            for name, value in tokens.items():
                row[f"priced_{name}"] = cast("int", row[f"priced_{name}"]) + (value or 0)
        spend = record.get("spend_usd")
        if spend is None:
            row["unknown_cost_sessions"] = cast("int", row["unknown_cost_sessions"]) + 1
        elif isinstance(spend, int | float) and not isinstance(spend, bool) and spend >= 0:
            spent[key] = spent.get(key, Decimal(0)) + Decimal(str(spend))
        else:
            raise RefusedError("a spend record with a spend that is negative or not a number")
    # Rounded once per row, so many small calls are not lost. A row none of whose calls has a cost has none: unknown.
    for key, total in spent.items():
        sums[key]["cost_microusd"] = round(total * MILLION)
    return [DayRow.model_validate({"date": day, "caller": caller, "model": None if model == NONE else model, **counts})
            for (day, caller, model), counts in sorted(sums.items())]


def _count(value: object, name: str) -> int | None:
    """A token count: None when the record has none, refused when it is negative or not a whole number."""
    if value is None:
        return None
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    raise RefusedError(f"a spend record with {name} negative or not a whole number")


def praxis_rows(lines: Iterable[str], zone: ZoneInfo) -> list[DayRow]:
    """Attempts and merges per date and family, from the old engine's per-issue history."""
    sums: dict[tuple[date, str, str], dict[str, int]] = {}
    for line in lines:
        if not line.strip():
            continue
        item = cast("object", json.loads(line))
        history = cast("Mapping[str, object]", item).get("history") if isinstance(item, dict) else None
        if not isinstance(history, list):
            raise RefusedError("a history line that is not an object with a list history")
        given_repo = cast("Mapping[str, object]", item).get("repo")
        repo = given_repo if isinstance(given_repo, str) and given_repo else NONE
        family: str | None = None
        for event in cast("list[object]", history):
            if not isinstance(event, dict):
                raise RefusedError("a history event that is not an object")
            step = cast("Mapping[str, object]", event)
            stage, at = step.get("stage"), step.get("at")
            if stage == "drafted":
                given = step.get("family")
                family = given if isinstance(given, str) and given else None
                counts = sums.setdefault((_day(at, zone), family or NONE, repo), {"attempts": 0, "merged": 0})
                counts["attempts"] += 1
            elif stage == "landed":
                counts = sums.setdefault((_day(at, zone), family or NONE, repo), {"attempts": 0, "merged": 0})
                counts["merged"] += 1
    return [DayRow.model_validate({"date": day, "model": None if family == NONE else family, "role": "writer",
                                   "repository": None if repo == NONE else repo, **counts})
            for (day, family, repo), counts in sorted(sums.items())]


class _S3(Protocol):
    def get_object(self, *, Bucket: str, Key: str) -> Mapping[str, object]: ...  # noqa: N803
    def get_paginator(self, name: str) -> object: ...


def _body(s3: _S3, bucket: str, key: str) -> bytes:
    return cast("_Readable", s3.get_object(Bucket=bucket, Key=key)["Body"]).read()


class _Readable(Protocol):
    def read(self) -> bytes: ...


def newest_export(s3: _S3, bucket: str, prefix: str) -> str:
    pages = cast("Iterable[Mapping[str, object]]", cast("_Paginator", s3.get_paginator("list_objects_v2")).paginate(
        Bucket=bucket, Prefix=prefix))
    found = [(cast("datetime", item["LastModified"]), cast("str", item["Key"]))
             for page in pages for item in cast("list[Mapping[str, object]]", page.get("Contents", []))
             if fnmatch(cast("str", item["Key"]).rpartition("/")[2], EXPORT)]
    if not found:
        raise RefusedError("no router-spend export under the prefix")
    return max(found)[1]


class _Paginator(Protocol):
    def paginate(self, **kwargs: str) -> object: ...


def read_source(s3: _S3, bucket: str, settings: Settings, source: Source) -> tuple[list[DayRow], set[date]]:
    """The source's rows, and the dates it covers: those of its rows, and for the router every date it has a call on,
    so a date whose calls all belong to callers left out still replaces what was stored for it."""
    zone = ZoneInfo(settings.zone)
    if source.kind == "shipru_record":
        rows = shipru_rows(json.loads(_body(s3, bucket, source.key)))
    elif source.kind == "router_export":
        document = cast("object", json.loads(gzip.decompress(_body(s3, bucket, newest_export(s3, bucket, source.key)))))
        rows = router_rows(document, zone, settings.own_source_callers)
        covered = {row.date for row in rows} | export_dates(document, zone)
        if covered and max(covered) > datetime.now(zone).date():
            raise RefusedError(f"{source.name}: a call after today")
        return rows, covered
    else:
        rows = praxis_rows(_body(s3, bucket, source.key).decode().splitlines(), zone)
    return rows, {row.date for row in rows}


def export_dates(document: object, zone: ZoneInfo) -> set[date]:
    records = cast("Mapping[str, object]", document).get("spend_records") if isinstance(document, dict) else None
    return {_day(cast("Mapping[str, object]", record).get("started_at"), zone)
            for record in cast("list[object]", records or []) if isinstance(record, dict)}


@dataclass
class Stored:
    kept: dict[str, list[date]] = field(default_factory=dict)
    missing: dict[str, list[date]] = field(default_factory=dict)


def store(cursor: Cursor, settings: Settings, loaded: Mapping[str, Sequence[Row]], yesterday: date,
          now: datetime, covered: Mapping[str, Collection[date]] | None = None) -> Stored:
    """Replace each source's rows of the dates it lists, share out the plans' prices, and find kept and missing dates."""
    schema = settings.schema_name
    counts_ddl = ", ".join(f"{name} bigint" for name in COUNTS)
    cursor.execute(create_schema(schema))
    cursor.execute(TABLE.format(schema=schema, counts=counts_ddl))
    cursor.execute(VIEW.format(schema=schema, counts=", ".join(COUNTS)))
    cursor.execute(COVERED.format(schema=schema))
    insert = INSERT.format(schema=schema)
    touched: set[date] = set()
    listed: dict[str, list[date]] = {}
    result = Stored()
    for name, rows in loaded.items():
        dates = listed[name] = sorted({row.key[1] for row in rows} | set((covered or {}).get(name, ())))
        touched.update(dates)
        cursor.execute(COVER.format(schema=schema), (name, dates))
        cursor.execute(DELETE.format(schema=schema), (name, dates))
        for row in rows:
            cursor.execute(insert, (*row.key, *(row.counts[c] for c in COUNTS), row.payment, row.plan,
                                    row.plan_day_usd, row.paid_usd, row.api_usd, row.api_unpriced_sessions, now))
        cursor.execute(KEPT.format(schema=schema), (name, dates))
        result.kept[name] = [cast("date", found) for (found,) in cursor.fetchall()]
    routers = [source.name for source in settings.sources if source.kind == "router_export"]
    for source in settings.sources:
        if source.kind == "router_export" and source.name in listed:
            cursor.execute(COUNTED_ELSEWHERE.format(schema=schema), (source.name, listed[source.name], routers))
    # Rows kept from earlier runs follow the settings too: a model moved onto a plan, off one or between two.
    cursor.execute(MODELS.format(schema=schema), (sorted(touched),))
    for model, day in cursor.fetchall():
        plan = plan_for(settings, cast("str", model), cast("date", day))
        cursor.execute(PAYMENT.format(schema=schema), {"payment": "plan" if plan else "api",
                                                       "plan": plan.name if plan else NONE, "model": model,
                                                       "dates": [day]})
    plans = {plan.name: plan for plan in settings.plans.values()}
    for day in sorted(touched):
        for plan in plans.values():
            cursor.execute(PLAN_PRICE.format(schema=schema), (plan_day_usd(plan, day), plan.name, day))
    cursor.execute(PLAN_SHARE.format(schema=schema), (sorted(touched),))
    for source in settings.sources:
        if not source.daily:
            continue
        dates = listed.get(source.name, [])
        cursor.execute(MISSING.format(schema=schema), (source.name, yesterday, dates))
        result.missing[source.name] = [cast("date", found) for (found,) in cursor.fetchall()]
    return result


def _dates(found: Sequence[date]) -> str:
    """Every date, with each run of consecutive dates as one range, so a long gap stays short."""
    runs: list[list[date]] = []
    for day in sorted(found):
        if runs and day - runs[-1][-1] == timedelta(days=1):
            runs[-1].append(day)
        else:
            runs.append([day])
    return ", ".join(run[0].isoformat() if len(run) == 1 else f"{run[0].isoformat()} to {run[-1].isoformat()}"
                     for run in runs)


def expected(settings: Settings) -> tuple[str, ...]:
    """The record's keys: ``load``, ``kept``, and ``missing_<source>`` for each daily source."""
    return ("load", "kept", *(f"missing_{source.name}" for source in settings.sources if source.daily))


def measure(settings: Settings, bucket: str, check_id: str, publish: bool, now: datetime) -> list[Measurement]:
    run_id = uuid4().hex
    today = now.astimezone(ZoneInfo(settings.zone)).date()
    missing_keys = expected(settings)[2:]

    def stated(key: str, state: Literal["ok", "attention", "unknown"], detail: str) -> Measurement:
        step_log(check_id, key, run_id, state=state, detail=detail)
        return Measurement(key=key, state=state, detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now)

    def failed(load: Literal["ok", "unknown"], detail: str, why: str) -> list[Measurement]:
        return [stated("load", load, detail), stated("kept", "unknown", why),
                *(stated(key, "unknown", why) for key in missing_keys)]

    s3 = cast("_S3", importlib.import_module("boto3").client("s3"))
    read: dict[str, list[DayRow]] = {}
    covered: dict[str, set[date]] = {}
    for source in settings.sources:
        try:
            read[source.name], covered[source.name] = read_source(s3, bucket, settings, source)
        except RefusedError as exc:
            return failed("unknown", f"nothing stored: {exc}", "not read")
        except Exception as exc:  # noqa: BLE001 - say which source, by the error's type only
            return failed("unknown", f"nothing stored: {source.name} not read ({type(exc).__name__})", "not read")
    # A caller that another source's rows name is left out of the router's rows, so its calls count once.
    elsewhere = ({row.caller or source.caller for source in settings.sources if source.kind != "router_export"
                  for row in read[source.name]}
                 | {source.caller for source in settings.sources if source.kind != "router_export"}) - {None, NONE}
    loaded: dict[str, list[Row]] = {}
    for source in settings.sources:
        rows = read[source.name]
        if source.kind == "router_export":
            rows = [row for row in rows if row.caller not in elsewhere]
        try:
            loaded[source.name] = priced(settings, source, rows, today)
        except RefusedError as exc:
            return failed("unknown", f"nothing stored: {exc}", "not read")
    sizes = ", ".join(f"{name} {len(rows)} rows" for name, rows in loaded.items())
    if not publish:
        print(json.dumps({name: [row.as_dict() for row in rows] for name, rows in loaded.items()}, default=str,
                         indent=1), flush=True)
        return failed("ok", f"nothing stored: a dry run; {sizes}", "not read: a dry run")
    import psycopg2

    try:
        with transaction(required_env("DATABASE_URL"), check_id, statement_seconds=120) as cursor:
            result = store(cursor, settings, loaded, today - timedelta(days=1), now, covered)
    except psycopg2.Error as exc:
        why = exc.pgcode or type(exc).__name__
        return failed("unknown", f"nothing stored: {why}", f"not read: {why}")
    # The record names every date, in ranges; the log lists them one by one.
    for step, found in (("kept", result.kept), ("missing_dates", result.missing)):
        for name, days in found.items():
            if days:
                step_log(check_id, step, run_id, source=name, dates=[day.isoformat() for day in days])
    kept = "; ".join(f"{name} kept {_dates(days)} it no longer lists" for name, days in result.kept.items() if days)
    # A source that stops listing a date it listed before is damaged or cut short: the rows stay, and it is a finding.
    measured = [stated("load", "ok", f"stored {sizes}"),
                stated("kept", "attention", kept) if kept else stated("kept", "ok", "every source lists every date")]
    for source in settings.sources:
        if not source.daily:
            continue
        days = result.missing.get(source.name, [])
        measured.append(stated(f"missing_{source.name}", "attention", f"no rows on {len(days)} dates: {_dates(days)}")
                        if days else stated(f"missing_{source.name}", "ok", "every date has its rows"))
    return measured


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.work_days", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    # The scheduled-check arguments, with this job's cadence as their default: it runs once a day.
    _ = parser.add_argument("--bucket", required=True, help="S3 bucket of the sources and of the check record")
    _ = parser.add_argument("--check-id", default="work-days", help="fleet check to publish (default %(default)s)")
    _ = parser.add_argument("--cadence-minutes", type=int, default=1440, help="minutes between runs (default %(default)s)")
    _ = parser.add_argument("--grace-minutes", type=int, default=120,
                            help="minutes a run may be late (default %(default)s)")
    _ = parser.add_argument("--publish", action="store_true", help="store and publish; only the scheduled unit does")
    _ = parser.add_argument("--config", type=Path, required=True, help="the settings: see class Settings")
    args = parser.parse_args(argv)
    check_id, publish, bucket = cast("str", args.check_id), cast("bool", args.publish), cast("str", args.bucket)
    try:
        settings = Settings.model_validate(load_private(cast("Path", args.config)))
    except ValidationError as exc:
        places = "; ".join(f"{'.'.join(map(str, error['loc']))}: {error['type']}" for error in exc.errors())
        parser.error(f"the settings are not valid: {places}")
    except (OSError, UnreadableError) as exc:
        parser.error(f"the settings cannot be read ({type(exc).__name__})")
    try:
        _ = ZoneInfo(settings.zone)
    except (KeyError, ValueError):
        parser.error("the settings name a zone that does not exist")
    now = datetime.now(timezone.utc)
    return run_check(check_id, lambda: measure(settings, bucket, check_id, publish, now), label="Daily figures per model",
                     expected=expected(settings), bucket=bucket, cadence_minutes=cast("int", args.cadence_minutes),
                     grace_minutes=cast("int", args.grace_minutes), publish=publish)


__all__ = ["DayRow", "Row", "Settings", "Source", "expected", "main", "measure", "praxis_rows", "priced", "router_rows",
           "shipru_rows", "store"]

if __name__ == "__main__":
    raise SystemExit(main())
