"""List the work that has stood still too long, from records that other jobs already keep.

    python -m nousergon_lib.stuck_work --config FILE [--publish]

For whoever has to get it moving again: a person, or an agent that is woken only when there is something new. It reads
files under ``ops/checks/`` in the bucket and nothing else, so it needs no login of its own and adds no load to what it
watches. The config file is YAML (:class:`Config`)::

    check_id: stuck-work
    bucket: example-bucket
    cadence_minutes: 60
    grace_minutes: 30
    sources:
      copy: {record: console-copy/console.sqlite, hours: 3}
      reviews: {record: review-wait/rows.json, hours: 3}
    finders:
      review:
        hours: 1
        reads: [reviews]
        sql: SELECT row->>'title' AS what, row->>'url' AS item, row->>'since' AS since FROM reviews

A source that ends in ``.sqlite`` (:mod:`nousergon_lib.table_copy` makes one) is attached under its name: ``copy.issues``.
Any other is JSON, and its list ``rows`` (or the one that ``list`` names) becomes a table of that name with one column,
``row``, so that an empty list is a table too. ``hours`` is the age at which a source is too old to be believed, by its
own word: ``copy_info`` in a database, ``generated_utc`` or ``ran_at`` in JSON. One from the future is not believed either.

A finder is a query over copies of the sources that it names in ``reads``, and of no others. It returns ``item``,
``what`` and ``since`` for everything that waits; a row counts as stuck once ``hours`` have passed since then. Where
``since`` is null, it is the item's last known date, or when a run first saw it: ``seen.json`` keeps that.
An item that a finder returns twice counts once, with its longest wait.
``rows.json`` holds the stuck ones, the longest wait first::

    {"generated_utc": "...", "rows": [{"kind": "review", "item": "https://...", "what": "...", "since": "...", "hours": 5.2}]}

A source that is missing, too old or of another shape is itself a row, of the kind ``blind``, and the measurement ``sources`` is
``attention``: a list that can't see must not look short. A finder that reads such a source is left out of that run. A query that
is wrong, or returns a date that is no date or still to come, fails the run and changes nothing. A rehearsal reads the real
sources and keeps a history of its own.

Standard considered: alerting rules, such as Prometheus's ``for:``. They tell of a value that a metric holds; this lists
work items, each with its own age, from tables, and adds no server.
"""

from __future__ import annotations

import argparse
import importlib
import json
import sqlite3
import sys
import tempfile
from collections.abc import Mapping, Sequence
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Protocol, cast

from krepis.rehearsal import namespaced_key, rehearsal_token
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, model_validator

from nousergon_lib.check_settings import CheckSettings
from nousergon_lib.config_args import read_config
from nousergon_lib.fleet_check_result import CHECKS_PREFIX
from nousergon_lib.run_check import Measurement, run_check, store_rows

COLUMNS = ["item", "since", "what"]
#: The kind of a row that names a source the run could not use.
BLIND = "blind"

#: How far the clock of whoever wrote a record may be ahead, or its write behind the start of this run.
CLOCKS = timedelta(minutes=5)

Name = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z_]*$")]
Hours = Annotated[int, Field(gt=0)]


class Source(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    #: Below ``ops/checks/``.
    record: Annotated[str, StringConstraints(min_length=1)]
    hours: Hours
    list: str = "rows"


class Finder(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    hours: Hours
    #: The names of its sources. SQLite attaches at most ten databases.
    reads: list[Name] = Field(min_length=1, max_length=10)
    sql: Annotated[str, StringConstraints(min_length=1)]


class Config(CheckSettings):
    """The operator's config file."""

    bucket: Annotated[str, StringConstraints(min_length=1)]
    sources: dict[Name, Source] = Field(min_length=1)
    finders: dict[Name, Finder] = Field(min_length=1)

    @model_validator(mode="after")
    def _names(self) -> Config:
        if BLIND in self.finders:
            raise ValueError("no finder may be named blind: that is the kind of a source that can't be read")
        if any(name in {"main", "temp"} or name.startswith("sqlite_") for name in self.sources):
            raise ValueError("no source may be named main, temp or sqlite_...: SQLite keeps these names for itself")
        if any(name not in self.sources for finder in self.finders.values() for name in finder.reads):
            raise ValueError("a finder reads a source that is not in sources")
        return self


class _Body(Protocol):
    def read(self) -> bytes: ...


class S3(Protocol):
    def get_object(self, *, Bucket: str, Key: str) -> Mapping[str, object]: ...  # noqa: N803 - boto3's spelling


def fetch(s3: S3, bucket: str, key: str) -> bytes | None:
    """The object, or None where there is none."""
    try:
        return cast("_Body", s3.get_object(Bucket=bucket, Key=key)["Body"]).read()
    except Exception as error:
        # Read off the exception, because boto3 is not a dependency of this package's base install.
        response = cast("dict[str, dict[str, str]]", getattr(error, "response", {}))
        if response.get("Error", {}).get("Code") != "NoSuchKey":
            raise
        return None


def moment(value: object) -> datetime:
    try:
        made = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        made = None
    if made is None or made.tzinfo is None:
        raise ValueError("the record does not say when it was made")
    return made


def attach(db: sqlite3.Connection, name: str, source: Source, body: bytes, folder: Path) -> datetime:
    """Attaches the source as a database of its own name and returns when it was made; ValueError when it is not whole."""
    if source.record.endswith(".sqlite"):
        file = folder / f"{name}.sqlite"
        _ = file.write_bytes(body)
        try:
            _ = db.execute(f'ATTACH DATABASE ? AS "{name}"', (str(file),))
            sound = db.execute(f'PRAGMA "{name}".quick_check(1)').fetchone() == ("ok",)
            made = db.execute(f'SELECT copied_at FROM "{name}".copy_info').fetchone()  # noqa: S608 - a checked name
        except sqlite3.DatabaseError:
            sound, made = False, None
        if not sound or not made:
            raise ValueError("the record is not a whole copy")
        return moment(cast("object", made[0]))
    try:
        document = cast("object", json.loads(body))
    except ValueError:
        raise ValueError("the record is not JSON") from None
    fields = cast("dict[str, object]", document) if isinstance(document, dict) else {}
    rows = fields.get(source.list)
    if not isinstance(rows, list):
        raise ValueError(f"the record has no list {source.list}")  # noqa: TRY004 - the record is wrong, not a caller
    # In main, where SQLite looks before it looks in any copy: a copy's table of the same name can't take its place.
    _ = db.execute(f'CREATE TABLE main."{name}" (row TEXT)')
    _ = db.executemany(f'INSERT INTO main."{name}" VALUES (?)',  # noqa: S608 - a checked name
                       [(json.dumps(row, ensure_ascii=False),) for row in cast("list[object]", rows)])
    return moment(fields.get("generated_utc", fields.get("ran_at")))


def find(sources: Mapping[str, tuple[Source, bytes]], sql: str) -> list[dict[str, str | None]]:
    """What the query returns from copies of these sources alone, so that no query meets another's sources or writes."""
    with tempfile.TemporaryDirectory() as folder, closing(sqlite3.connect(":memory:")) as db:
        for name, (source, body) in sources.items():
            _ = attach(db, name, source, body, Path(folder))
        cursor = db.execute(sql)
        names = [cast("str", column[0]) for column in cursor.description or ()]
        if sorted(names) != COLUMNS:
            raise ValueError("a finder must return item, what and since")
        rows = [dict(zip(names, cast("tuple[object, ...]", row), strict=True)) for row in cursor]
    if any(not isinstance(value, str) and value is not None for row in rows for value in row.values()) or not all(
            row["item"] for row in rows):
        raise ValueError("a finder must return text, and an item in every row")
    return cast("list[dict[str, str | None]]", rows)


def measure(config: Config, s3: S3, now: datetime, publish: bool) -> list[Measurement]:
    blind: dict[str, str] = {}
    bodies: dict[str, tuple[Source, bytes]] = {}
    for name, source in config.sources.items():
        body = fetch(s3, config.bucket, f"{CHECKS_PREFIX}{source.record}")
        if body is None:
            blind[name] = "the record is missing"
            continue
        bodies[name] = source, body
        with tempfile.TemporaryDirectory() as folder, closing(sqlite3.connect(":memory:")) as db:
            try:
                age = now - attach(db, name, source, body, Path(folder))
            except ValueError as error:
                blind[name] = str(error)
                continue
        if age >= timedelta(hours=source.hours):
            blind[name] = f"the record is {age.total_seconds() / 3600:.0f} hours old"
        elif age < -CLOCKS:
            blind[name] = "the record says that it was made in the future"
    found = {kind: find({name: bodies[name] for name in finder.reads}, finder.sql)
             for kind, finder in config.finders.items() if not any(name in blind for name in finder.reads)}
    for name, what in blind.items():
        found.setdefault(BLIND, []).append(
            {"item": name, "what": f"{config.sources[name].record}: {what}", "since": None})

    before = fetch(s3, config.bucket, namespaced_key(f"{CHECKS_PREFIX}{config.check_id}/seen.json", rehearsal_token()))
    old = cast("dict[str, list[dict[str, str]]]", json.loads(before))["rows"] if before else []
    first = {(row["kind"], row["item"]): row["since"] for row in old}
    waits: dict[tuple[str, str], tuple[datetime, str, str | None]] = {}
    for kind, rows in found.items():
        for row in rows:
            key = kind, cast("str", row["item"])
            since = first.get(key, now.isoformat()) if row["since"] is None else row["since"]
            began = datetime.fromisoformat(since)
            if began > now + CLOCKS:
                raise ValueError(f"the finder {kind} returned a date that is still to come")
            if key not in waits or began < waits[key][0]:
                waits[key] = began, since, row["what"]
    # What a blind finder saw before stays, so that its items keep their age.
    seen = [row for row in old if row["kind"] in config.finders and row["kind"] not in found]
    seen += [{"kind": kind, "item": item, "since": since} for (kind, item), (_, since, _) in waits.items()]
    stuck: list[dict[str, object]] = []
    for (kind, item), (began, since, what) in sorted(waits.items(), key=lambda wait: wait[1][0]):
        hours = (now - began).total_seconds() / 3600
        if kind == BLIND or hours >= config.finders[kind].hours:
            stuck.append({"kind": kind, "item": item, "what": what, "since": since, "hours": round(hours, 1)})
    store_rows(config.check_id, seen, bucket=config.bucket, now=now, publish=publish, name="seen")
    store_rows(config.check_id, stuck, bucket=config.bucket, now=now, publish=publish)

    counts = {kind: sum(row["kind"] == kind for row in stuck) for kind in config.finders}
    age = timedelta(minutes=config.cadence_minutes)
    return [
        Measurement(key="sources", state="attention" if blind else "ok", observed_at=now, max_age=age, final_at=now,
                    detail="; ".join(f"{config.sources[name].record}: {what}" for name, what in blind.items())
                    or f"{len(config.sources)} records read"),
        Measurement(key="stuck", state="ok", value=len(stuck), observed_at=now, max_age=age, final_at=now,
                    detail=f"{len(stuck)} stuck: " + ", ".join(f"{count} {kind}" for kind, count in counts.items())),
    ]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.stuck_work", description=__doc__, allow_abbrev=False,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    loaded = read_config(parser, argv, Config, component="stuck_work")
    if loaded is None:
        return 1
    config, publish = loaded
    now = datetime.now(timezone.utc)  # before run_check starts, which refuses an ok that became final later

    def work() -> list[Measurement]:
        return measure(config, cast("S3", importlib.import_module("boto3").client("s3")), now, publish)

    return run_check(
        config.check_id, work, label="Work that stands still", expected=("sources", "stuck"), bucket=config.bucket,
        cadence_minutes=config.cadence_minutes, grace_minutes=config.grace_minutes, publish=publish)


if __name__ == "__main__":
    sys.exit(main())
