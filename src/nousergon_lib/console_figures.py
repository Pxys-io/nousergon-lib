"""Compare the console's scripted figures with their S3 sources.

SQLite's JSON functions run the SQL already in figures.json without a warehouse
(dbt) or a table-testing framework (Great Expectations, Soda), neither of which
reads figures off a page. Each query gets its own in-memory database. With
``--publish``, the verdict and the final findings (``rows.json``) are stored in
S3. No state is carried from one run into the next.
"""

from __future__ import annotations

import argparse
import importlib
import json
import math
import re
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from pathlib import Path
from time import sleep
from typing import Annotated, Literal, Protocol, TypeVar, cast
from urllib.parse import quote

from krepis.http_retry import request_with_retry
from krepis.rehearsal import namespaced_key, rehearsal_token
from krepis.strict_config import json_document
from pydantic import BaseModel, ConfigDict, Field, model_validator

from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.run_check import Measurement, add_arguments, run_check, store_rows

_CHECK_ID = "console-figures"
_OUTCOMES = ("wrong", "unread")
_WHOLE = r"(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)"
_DECIMAL = rf"{_WHOLE}(?:\.[0-9]+)?"
_NUMBERS = {
    "usd": re.compile(rf"(-?)\$({_DECIMAL})"),
    "pct": re.compile(rf"(-?)({_DECIMAL})%"),
    "count": re.compile(rf"(-?)({_WHOLE})"),
}
# What a tile shows for a number that its page doesn't have.
_MISSING = re.compile(r"–(?:(?: of |/)–)?|not known")
_FRACTION = re.compile(rf"({_WHOLE})(?: of |/)({_WHOLE})")
# The page writes a tile as "- label: value (note) [COLOUR]", and leaves out an empty note.
_COLOUR = re.compile(r" \[(?:GREEN|AMBER|RED|GREY)(?:, not known)?\]$")
# Without a declaration for a longer label, a colon before a numeric value still
# identifies that line as another tile, not as a malformed number on this tile.
_LABEL_SUFFIX = re.compile(r"^[^0-9$–-].*: [-$0-9–]")
_NonEmpty = Annotated[str, Field(min_length=1)]
_ToleranceAmount = Annotated[float, Field(ge=0, allow_inf_nan=False)]
_Number = int | float
_T = TypeVar("_T")


class _Tolerance(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    abs: _ToleranceAmount = 0
    rel: _ToleranceAmount = 0


class _Figure(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    check: Literal["script"]
    page: _NonEmpty
    label: Annotated[str, Field(pattern=r"^[^\r\n]+$")]
    unit: Literal["usd", "pct", "count", "fraction", "text"]
    sources: Annotated[dict[Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z_0-9]*$")], _NonEmpty], Field(min_length=1)]
    sql: _NonEmpty
    tolerance: _Tolerance | None = None

    @model_validator(mode="after")
    def _consistent(self) -> _Figure:
        if any(part in {"", ".", ".."} for part in self.page.split("/")):
            raise ValueError("page must be a relative page path")
        if "tolerance" in self.model_fields_set and (
            self.unit == "text" or self.tolerance is None or not self.tolerance.model_fields_set
        ):
            raise ValueError("tolerance requires a non-text unit and at least one bound")
        names = [table.lower() for name in self.sources for table in (name, f"{name}_doc")]
        if len(set(names)) != len(names):
            raise ValueError("source tables must have distinct names")
        return self


class _Judged(BaseModel):
    # Judged figures are a different kind of record; their other fields are not used here.
    check: Literal["judged"]


class _Figures(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    about: str
    figures: list[Annotated[_Figure | _Judged, Field(discriminator="check")]]


def _load(path: Path) -> list[_Figure]:
    figures = [item for item in _Figures.model_validate(json_document(path.read_text(encoding="utf-8"))).figures
               if isinstance(item, _Figure)]
    if not figures:
        raise ValueError("no scripted figures")
    if len({(item.page, item.label) for item in figures}) != len(figures):
        raise ValueError("scripted figures must name distinct tiles")
    return figures


def _tile(text: str, figure: _Figure, prefixes: set[str]) -> str:
    prefix = _prefix(figure)
    longer = tuple(other for other in prefixes if other != prefix and other.startswith(prefix))
    matches: list[str | None] = []
    for line in text.splitlines():
        if not line.startswith(prefix) or line.startswith(longer):
            continue
        rest = line.removeprefix(prefix)
        colour = _COLOUR.search(rest)
        shown = rest[:colour.start()] if colour else None
        if shown is not None and figure.unit != "text" and _LABEL_SUFFIX.search(shown):
            continue
        matches.append(shown)
    if len(matches) != 1 or matches[0] is None:
        raise ValueError("page has no unique tile with a colour")
    return matches[0]


def _query(figure: _Figure, documents: dict[str, object]) -> tuple[object, ...]:
    with closing(sqlite3.connect(":memory:")) as db:
        for name, document in documents.items():
            _table(db, f"{name}_doc", [document])
            rows = cast("dict[str, object]", document).get("rows") if isinstance(document, dict) else None
            if isinstance(rows, list):
                _table(db, name, cast("list[object]", rows))
        # The local config supplies one read query, not permission to open files or change the database.
        _ = db.execute("PRAGMA query_only = ON")
        _ = db.set_authorizer(_authorize_query)
        found = db.execute(figure.sql).fetchmany(2)
    if len(found) != 1 or len(found[0]) != (2 if figure.unit == "fraction" else 1):
        raise ValueError("query must return one row of the unit's width")
    return cast("tuple[object, ...]", found[0])


def _table(db: sqlite3.Connection, name: str, rows: Iterable[object]) -> None:
    quoted = '"' + name.replace('"', '""') + '"'
    _ = db.execute(f"CREATE TABLE {quoted} (j)")
    _ = db.executemany(f"INSERT INTO {quoted} VALUES (?)",  # noqa: S608 - quoted identifier
                       ((json.dumps(row, allow_nan=False),) for row in rows))


def _authorize_query(action: int, target: str | None, *_args: object) -> int:
    # JSON virtual tables declare their schema through this callback on SQLite 3.40.
    if (action == sqlite3.SQLITE_UPDATE and target in {"sqlite_master", "sqlite_schema"}) or action in {
        sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_RECURSIVE,
    }:
        return sqlite3.SQLITE_OK
    return sqlite3.SQLITE_DENY


def _number(value: object) -> _Number:
    if not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError("query must return a finite number")
    return value


def _without_note(shown: str) -> str:
    """A tile's value without the note in brackets that ends the line. A note may hold brackets of its own; one that is
    empty or isn't closed is no note, and the value then keeps it."""
    depth = 0
    for at in range(len(shown) - 1, 0, -1) if shown.endswith(")") else ():
        depth += {")": 1, "(": -1}.get(shown[at], 0)
        if depth == 0:
            return shown[:at - 1] if shown[at - 1] == " " and shown[at + 1:-1].strip() else shown
    return shown


def _compare(figure: _Figure, shown: str, row: tuple[object, ...]) -> tuple[bool, str | None, object]:
    """Return the comparison and its reportable values, omitting rejected page text. ``shown`` is a tile's value with its
    note, if it has one. A text that itself ends in brackets reads the same as a text with a note, so either may be right."""
    if figure.unit == "text":
        if not isinstance(row[0], str):
            raise ValueError("query must return text")
        return row[0] in (shown, _without_note(shown)), shown, row[0]
    shown = _without_note(shown)
    if figure.unit == "fraction":
        expected = None if all(part is None for part in row) else [_number(part) for part in row]
        match = _FRACTION.fullmatch(shown)
        if match is None:
            missing = _MISSING.fullmatch(shown)
            return expected is None and missing is not None, missing and shown, expected
        return [int(part.replace(",", "")) for part in match.groups()] == expected, shown, expected
    expected = None if row[0] is None else _number(row[0])
    match = _NUMBERS[figure.unit].fullmatch(shown)
    if match is None:
        missing = _MISSING.fullmatch(shown)
        return expected is None and missing is not None, missing and shown, expected
    if expected is None:
        return False, shown, expected
    sign, digits = match.groups()
    displayed = Fraction(sign + digits.replace(",", ""))
    actual = Fraction(str(expected))
    tolerance = Fraction(1, 2 * 10 ** len(digits.partition(".")[2]))
    if rule := figure.tolerance:
        tolerance = max(tolerance, Fraction(str(rule.abs)), abs(actual) * Fraction(str(rule.rel)))
    return abs(displayed - actual) <= tolerance, shown, expected


@dataclass(frozen=True)
class _Unread:
    why: str


def _read(keys: Iterable[str], reader: Callable[[str], _T]) -> dict[str, _T | _Unread]:
    found: dict[str, _T | _Unread] = {}
    for key in dict.fromkeys(keys):
        try:
            found[key] = reader(key)
        except Exception as exc:  # noqa: BLE001 - a failed read affects only its consumers
            found[key] = _Unread(failure_location(exc))
    return found


def _look(figure: _Figure, page: str | _Unread, prefixes: set[str], sources: dict[str, object]) -> dict[str, object] | None:
    row: dict[str, object] = {"page": figure.page, "label": figure.label, "shown": None, "expected": None}
    if isinstance(page, _Unread):
        return {**row, "outcome": "unread", "why": f"page: {page.why}"}
    for source in sources.values():
        if isinstance(source, _Unread):
            return {**row, "outcome": "unread", "why": f"source: {source.why}"}
    try:
        shown = _tile(page, figure, prefixes)
        right, shown_value, expected = _compare(figure, shown, _query(figure, sources))
    except (ValueError, sqlite3.Error, RecursionError) as exc:
        return {**row, "outcome": "unread", "why": failure_location(exc)}
    if right:
        return None
    return {**row, "outcome": "wrong", "shown": shown_value, "expected": expected,
            "why": "shown figure differs from the query"}


def _prefix(figure: _Figure) -> str:
    return f"- {figure.label}: "


def compare(figures: Sequence[_Figure], read_page: Callable[[str], str], read_source: Callable[[str], object],
            sleep: Callable[[float], None]) -> list[dict[str, object]]:
    """Read each needed input once per look and report only the final look of unresolved figures."""
    # A longer declared label owns its tile, even when it is no longer pending.
    prefixes: dict[str, set[str]] = {}
    for item in figures:
        prefixes.setdefault(item.page, set()).add(_prefix(item))
    pending = list(figures)
    rows: list[dict[str, object]] = []
    for attempt in range(3):
        if attempt:
            sleep(60)
        pages = _read((item.page for item in pending), read_page)
        sources = _read((key for item in pending for key in item.sources.values()), read_source)
        rows = []
        retry: list[_Figure] = []
        for item in pending:
            if row := _look(item, pages[item.page], prefixes[item.page],
                            {name: sources[key] for name, key in item.sources.items()}):
                rows.append(row)
                retry.append(item)
        if not retry:
            return rows
        pending = retry
    return rows


class _Body(Protocol):
    def read(self) -> bytes: ...
    def close(self) -> None: ...


class _S3(Protocol):
    def get_object(self, *, Bucket: str, Key: str) -> dict[str, _Body]: ...  # noqa: N803 - boto3's names


def _page(url: str) -> str:
    with request_with_retry(url, label="console page", max_attempts=1) as response:
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("page response is not a complete document")
        return response.content.decode("utf-8")


def _measure(path: Path, pages: str, bucket: str, check_id: str, publish: bool, now: datetime) -> list[Measurement]:
    figures = _load(path)
    s3 = cast("_S3", importlib.import_module("boto3").client("s3"))
    token = rehearsal_token()

    def read_source(key: str) -> object:
        with closing(s3.get_object(Bucket=bucket, Key=namespaced_key(key, token))["Body"]) as body:
            return json_document(body.read().decode("utf-8"))

    rows = compare(figures, lambda page: _page(f"{pages.rstrip('/')}/{quote(page)}"), read_source, sleep)
    store_rows(check_id, rows, bucket=bucket, now=datetime.now(timezone.utc), publish=publish)
    measured: list[Measurement] = []
    for key in _OUTCOMES:
        names = [f"{row['page']}: {row['label']}" for row in rows if row["outcome"] == key]
        count = len(names)
        detail = f"{count} {key}"
        if names:
            detail += ": " + ", ".join(names[:10])
        if count > 10:
            detail += f" and {count - 10} more"
        measured.append(Measurement(key=key, state=("attention" if key == "wrong" else "unknown") if count else "ok",
                                    detail=detail, value=float(count), observed_at=now, final_at=now,
                                    max_age=timedelta(minutes=30)))
    return measured


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.console_figures", description=__doc__)
    _ = parser.add_argument("--figures", required=True, type=Path, help="path to figures.json")
    _ = parser.add_argument("--pages", required=True, help="base URL for the console pages")
    add_arguments(parser, check_id=_CHECK_ID)
    args = parser.parse_args(argv)
    path, pages, bucket = cast(Path, args.figures), cast(str, args.pages), cast(str, args.bucket)
    check_id, publish = cast(str, args.check_id), cast(bool, args.publish)
    now = datetime.now(timezone.utc)
    return run_check(
        check_id, lambda: _measure(path, pages, bucket, check_id, publish, now), label="Console figures",
        expected=_OUTCOMES, bucket=bucket, publish=publish, cadence_minutes=cast(int, args.cadence_minutes),
        grace_minutes=cast(int, args.grace_minutes),
    )


if __name__ == "__main__":
    raise SystemExit(main())
