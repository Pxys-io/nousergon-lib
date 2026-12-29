"""Compare every figure shown on a console page with the source query behind it.

    python -m nousergon_lib.console_figures --figures FILE --pages URL --bucket BUCKET --check-id ID
        [--publish]

The figures file names the page and tile label of each figure, the SQL that computes its expected
value, its unit (``usd``, ``pct``, ``count``, ``fraction`` or ``text``), and the S3 sources the
query reads. A JSON source named ``spend`` becomes the table ``spend(j)``, one row per element of
its ``rows`` list, and ``spend_doc(j)`` holding the whole document. A source named ``copy`` is a
SQLite copy attached read-only; its ``copy_info.copied_at`` says how old the copy is. A source
record written after that moment is ``moved`` and is never called a mismatch.

The page index at ``--pages`` has one page slug per line; each page's text is at
``<pages>/<slug>``. Tile lines have the form ``- <label>: <value> (<note>) [<colour>]``; the label
is everything before the last ``: `` before the value.

``run_check`` publishes one verdict with measurements ``figures_checked``, ``mismatches``,
``moved`` and ``not_known``, plus one finding per mismatch, per missing tile, and per persistent
unknown. A query that tries to write, including ``delete`` or ``attach``, is refused before it
runs because the connection is read-only.
"""

from __future__ import annotations

import argparse
import importlib
import json
import re
import sqlite3
import tempfile
import urllib.request
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Literal, Protocol, cast
from urllib.parse import unquote, urlparse
from uuid import uuid4

from nousergon_lib import rehearsal
from nousergon_lib.argument_pattern import argument_pattern
from nousergon_lib.fleet_check_result import CHECKS_PREFIX, failure_location
from nousergon_lib.run_check import Measurement, run_check
from nousergon_lib.step_log import step_log

COMPONENT = "console-figures"
MAX_AGE = timedelta(hours=2)
MEASUREMENTS = ("figures_checked", "mismatches", "moved", "not_known")

Unit = Literal["usd", "pct", "count", "fraction", "text"]
Kind = Literal["json", "copy"]


class _S3(Protocol):
    def get_object(self, *, Bucket: str, Key: str) -> dict[str, object]: ...  # noqa: N803 - boto3's spelling

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str) -> object: ...  # noqa: N803


class _Boto3(Protocol):
    def client(self, name: str) -> object: ...


class _Readable(Protocol):
    def read(self) -> bytes: ...


@dataclass(frozen=True)
class Options:
    figures: Path
    pages: str
    bucket: str
    check_id: str
    publish: bool = False


@dataclass(frozen=True)
class Source:
    name: str
    key: str
    kind: Kind
    bucket: str | None = None
    local: Path | None = None


@dataclass(frozen=True)
class Tolerance:
    absolute: Decimal = Decimal(0)
    relative: Decimal = Decimal(0)


@dataclass(frozen=True)
class Entry:
    key: str
    page: str
    label: str
    unit: Unit
    sql: str
    sources: tuple[Source, ...]
    source_label: str = ""
    tolerance: Tolerance | None = None


@dataclass
class LoadedSource:
    source: Source
    document: object | None = None
    last_modified: datetime | None = None
    timestamps: tuple[datetime, ...] = ()
    path: Path | None = None
    copied_at: datetime | None = None
    error: str = ""


@dataclass(frozen=True)
class Parsed:
    kind: Literal["number", "fraction", "text"]
    number: Decimal | None = None
    numerator: Decimal | None = None
    denominator: Decimal | None = None
    text: str = ""
    qualifier: str = ""


@dataclass(frozen=True)
class Outcome:
    entry: Entry
    outcome: str
    detail: str
    finding: bool = False


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _mapping(value: object) -> dict[str, object] | None:
    if isinstance(value, dict):
        return cast("dict[str, object]", value)
    return None


def _first_text(values: dict[str, object], *names: str) -> str:
    for name in names:
        found = _text(values.get(name))
        if found:
            return found
    return ""


def _normalise_unit(value: object) -> Unit:
    name = _text(value).strip().lower()
    if name in ("usd", "dollars", "dollar", "money", "currency", "$"):
        return "usd"
    if name in ("pct", "percent", "percentage", "%"):
        return "pct"
    if name in ("count", "number", "integer", "int", "bytes", "size", "memory", "storage"):
        return "count"
    if name in ("fraction", "ratio"):
        return "fraction"
    return "text"


def _parse_iso(value: object) -> datetime | None:
    if isinstance(value, datetime):
        moment = value
    elif isinstance(value, str) and value.strip():
        text = value.strip().replace("Z", "+00:00")
        try:
            moment = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc)


def _timestamps(value: object, found: list[datetime]) -> None:
    if isinstance(value, dict):
        for key, item in cast("dict[object, object]", value).items():
            name = key.lower() if isinstance(key, str) else ""
            if (name.endswith("_at") or name in ("generated_utc", "timestamp", "written_utc", "updated_utc")
                    or name.endswith("_utc")) and isinstance(item, str):
                moment = _parse_iso(item)
                if moment is not None:
                    found.append(moment)
            _timestamps(item, found)
    elif isinstance(value, list):
        for item in cast("list[object]", value):
            _timestamps(item, found)


def _source(name: str, raw: object, default_bucket: str) -> Source:
    bucket = default_bucket
    local: Path | None = None
    kind_name = ""
    key = ""
    if isinstance(raw, str):
        key = raw
    else:
        values = _mapping(raw)
        if values is None:
            raise ValueError(f"source {name} has no key")
        key = _first_text(values, "key", "path", "url", "uri", "s3", "object", "file", "s3_key", "object_key")
        bucket = _text(values.get("bucket")) or default_bucket
        kind_name = (_first_text(values, "kind", "type", "format") or "").lower()
        file_name = _text(values.get("file"))
        if file_name and not key:
            key = file_name
    if key.startswith("s3://"):
        parsed = urlparse(key)
        bucket = parsed.netloc or bucket
        key = parsed.path.lstrip("/")
    elif key.startswith("file://"):
        local = Path(unquote(urlparse(key).path))
    elif key.startswith("/") and Path(key).exists():
        local = Path(key)
    if kind_name in ("copy", "sqlite", "sqlite3"):
        kind: Kind = "copy"
    elif kind_name in ("json", "json_rows", "json_doc"):
        kind = "json"
    else:
        kind = "copy" if name == "copy" or key.endswith((".sqlite", ".sqlite3")) else "json"
    if not key and local is None:
        raise ValueError(f"source {name} has no key")
    return Source(name=name, key=key, kind=kind, bucket=bucket, local=local)


def _source_specs(value: object) -> dict[str, object]:
    if isinstance(value, dict):
        return {str(key): item for key, item in cast("dict[object, object]", value).items()}
    if isinstance(value, list):
        found: dict[str, object] = {}
        for position, item in enumerate(cast("list[object]", value), start=1):
            if isinstance(item, str):
                found[item] = item
            else:
                values = _mapping(item)
                if values is not None:
                    name = _first_text(values, "name", "id", "source") or f"source{position}"
                    found[name] = values
        return found
    if isinstance(value, str) and value:
        return {value: value}
    return {}


def _entry_sources(raw_entry: dict[str, object], root: dict[str, object], bucket: str) -> tuple[Source, ...]:
    raw = raw_entry.get("sources")
    if raw is None:
        raw = raw_entry.get("inputs")
    if raw is None:
        raw = raw_entry.get("source")
    specs: dict[str, object] = {}
    if isinstance(raw, list):
        for item in cast("list[object]", raw):
            if isinstance(item, str):
                specs[item] = root.get(item, item)
            else:
                values = _mapping(item)
                if values is not None:
                    name = _first_text(values, "name", "id", "source") or _first_text(values, "key")
                    if name and name in root and len(values) == 1:
                        specs[name] = root[name]
                    elif name:
                        specs[name] = values
    elif isinstance(raw, dict):
        for name, item in cast("dict[object, object]", raw).items():
            label = str(name)
            if isinstance(item, str) and item in root:
                specs[label] = root[item]
            else:
                specs[label] = item
    elif isinstance(raw, str):
        specs[raw] = root.get(raw, raw)
    else:
        specs = dict(root)
    if not specs and root:
        specs = dict(root)
    return tuple(_source(name, spec, bucket) for name, spec in sorted(specs.items()))


def _root_sources(document: object) -> dict[str, object]:
    values = _mapping(document)
    if values is None:
        return {}
    for name in ("sources", "inputs", "keys"):
        if name in values:
            specs = _source_specs(values[name])
            if specs:
                copy_spec = values.get("copy")
                if isinstance(copy_spec, (str, dict)):
                    specs.setdefault("copy", copy_spec if isinstance(copy_spec, str) else cast("dict[str, object]", copy_spec))
                return specs
    if "copy" in values and isinstance(values["copy"], (str, dict)):
        return {"copy": values["copy"]}
    return {}


def _extract_raw_entries(document: object) -> list[object]:
    if isinstance(document, list):
        return list(cast("list[object]", document))
    values = _mapping(document)
    if values is None:
        raise ValueError("figures file must be an object or a list")
    for name in ("scripts", "figures", "entries", "tiles"):
        if name in values:
            found = values[name]
            if isinstance(found, list):
                return list(cast("list[object]", found))
            if isinstance(found, dict):
                return [
                    {"id": key, **cast("dict[str, object]", item)}
                    for key, item in cast("dict[object, object]", found).items()
                    if isinstance(item, dict)
                ]
    if "sql" in values:
        return [values]
    if values and all(_mapping(item) is not None for item in values.values()):
        return [
            {"id": key, **cast("dict[str, object]", item)}
            for key, item in cast("dict[object, object]", values).items()
            if isinstance(item, dict)
        ]
    return []


def _tolerance(value: object) -> Tolerance | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal, str)):
        absolute = _decimal(value)
        return Tolerance(absolute=absolute) if absolute is not None else None
    values = _mapping(value)
    if values is None:
        return None
    absolute = _decimal(values.get("abs", values.get("absolute")))
    relative = _decimal(values.get("rel", values.get("relative")))
    if absolute is None and relative is None:
        return None
    return Tolerance(absolute=absolute or Decimal(0), relative=relative or Decimal(0))


def _entry_key(raw: dict[str, object], page: str, label: str, position: int, used: set[str]) -> str:
    base = _first_text(raw, "key", "id", "figure", "name")
    if not base:
        base = f"{page}: {label}" if page and label else label or f"figure-{position}"
    key = base
    suffix = 2
    while key in used:
        key = f"{base} #{suffix}"
        suffix += 1
    used.add(key)
    return key


def _entries(document: object, bucket: str) -> list[Entry]:
    root = _root_sources(document)
    document_values = _mapping(document) or {}
    default_tolerance = _tolerance(document_values.get("tolerance") or document_values.get("approx")
                                  or document_values.get("compare"))
    if default_tolerance is None:
        defaults = _mapping(document_values.get("defaults")) or {}
        default_tolerance = _tolerance(defaults.get("tolerance") or defaults.get("compare"))
    unit_tolerances: dict[Unit, Tolerance] = {}
    raw_tolerances = _mapping(document_values.get("tolerances"))
    if raw_tolerances is not None:
        if "abs" in raw_tolerances or "rel" in raw_tolerances or "absolute" in raw_tolerances or "relative" in raw_tolerances:
            default_tolerance = _tolerance(raw_tolerances) or default_tolerance
        else:
            for name, raw_tolerance in raw_tolerances.items():
                parsed = _tolerance(raw_tolerance)
                if parsed is not None:
                    unit_tolerances[_normalise_unit(name)] = parsed
    entries: list[Entry] = []
    used: set[str] = set()
    for position, raw_item in enumerate(_extract_raw_entries(document), start=1):
        raw = _mapping(raw_item)
        if raw is None:
            raise ValueError(f"figure {position} is not an object")
        script = raw.get("script")
        if isinstance(script, dict):
            raw = {**cast("dict[str, object]", script), **raw}
        elif isinstance(script, str) and not raw.get("sql"):
            raw = {**raw, "sql": script}
        page_value = raw.get("page")
        if isinstance(page_value, dict):
            page = _first_text(cast("dict[str, object]", page_value), "slug", "id", "name")
        else:
            page = _first_text(raw, "page", "slug", "page_slug", "page_id")
        label_value = raw.get("label")
        if isinstance(label_value, dict):
            label = _first_text(cast("dict[str, object]", label_value), "label", "text", "name")
        else:
            label = _first_text(raw, "label", "tile", "title")
        if not label:
            label = _first_text(raw, "name")
        unit = _normalise_unit(raw.get("unit") or raw.get("format"))
        sql = _first_text(raw, "sql", "query", "select")
        sources = _entry_sources(raw, root, bucket)
        source_label = _text(raw.get("source_description"))
        tolerance = (_tolerance(raw.get("tolerance")) or _tolerance(raw.get("approx"))
                     or _tolerance(raw.get("compare")) or unit_tolerances.get(unit) or default_tolerance)
        entries.append(Entry(
            key=_entry_key(raw, page, label, position, used),
            page=page, label=label, unit=unit, sql=sql, sources=sources, source_label=source_label,
            tolerance=tolerance,
        ))
    return entries


def _read_text(location: str) -> str:
    parsed = urlparse(location)
    if parsed.scheme in ("http", "https"):
        request = urllib.request.Request(  # noqa: S310 - operator-supplied page URL
            location, headers={"User-Agent": "nousergon-lib/console-figures"})
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310 - operator-supplied page URL
            return cast("bytes", response.read()).decode("utf-8")
    if parsed.scheme == "file":
        return Path(unquote(parsed.path)).read_text(encoding="utf-8")
    return Path(location).read_text(encoding="utf-8")


def _page_url(pages: str, slug: str) -> str:
    parsed = urlparse(pages)
    if parsed.scheme in ("http", "https", "file"):
        return f"{pages.rstrip('/')}/{slug.lstrip('/')}"
    path = Path(pages)
    local = path.parent / slug.lstrip("/")
    if path.is_file() and local.exists():
        return str(local)
    return f"{pages.rstrip('/')}/{slug.lstrip('/')}"


def _strip_note(body: str) -> str:
    stripped = body.rstrip()
    if not stripped.endswith(")"):
        return stripped
    depth = 0
    for position in range(len(stripped) - 1, -1, -1):
        if stripped[position] == ")":
            depth += 1
        elif stripped[position] == "(":
            depth -= 1
            if depth == 0:
                return stripped[:position].rstrip()
    return stripped


def _parse_tiles(text: str) -> dict[str, str]:
    tiles: dict[str, str] = {}
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("- "):
            continue
        body = stripped[2:].strip()
        body = re.sub(r"\s*\[[^\[\]]*\]\s*$", "", body)
        body = _strip_note(body)
        label, separator, value = body.rpartition(": ")
        if not separator:
            label, separator, value = body.rpartition(":")
        if separator:
            label, value = label.strip(), value.strip()
            if label and value:
                tiles[label] = value
    return tiles


def _fetch_bytes(source: Source, s3: _S3) -> tuple[bytes, datetime | None]:
    if source.local is not None:
        return source.local.read_bytes(), datetime.fromtimestamp(source.local.stat().st_mtime, tz=timezone.utc)
    bucket = source.bucket
    if not bucket:
        raise ValueError("source has no bucket")
    response = s3.get_object(Bucket=bucket, Key=source.key)
    raw_body = response["Body"]
    data = raw_body if isinstance(raw_body, bytes) else cast("_Readable", raw_body).read()
    modified = _parse_iso(response.get("LastModified"))
    return data, modified


def _load_json(source: Source, s3: _S3) -> LoadedSource:
    try:
        data, modified = _fetch_bytes(source, s3)
        document = cast("object", json.loads(data.decode("utf-8")))
        stamps: list[datetime] = []
        _timestamps(document, stamps)
        return LoadedSource(source=source, document=document, last_modified=modified, timestamps=tuple(stamps))
    except Exception as exc:  # noqa: BLE001 - an unreadable source makes its entries unknown, never a match
        return LoadedSource(source=source, error=type(exc).__name__)


def _load_copy(source: Source, s3: _S3, folder: Path) -> LoadedSource:
    try:
        data, modified = _fetch_bytes(source, s3)
        path = folder / f"copy-{abs(hash((source.bucket, source.key)))}.sqlite"
        _ = path.write_bytes(data)
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as connection:
            row = connection.execute("SELECT copied_at FROM copy_info LIMIT 1").fetchone()
        if row is None:
            raise ValueError("copy_info is empty")
        copied_at = _parse_iso(row[0])
        if copied_at is None:
            raise ValueError("copy_info.copied_at is not a time")
        return LoadedSource(source=source, last_modified=modified, path=path, copied_at=copied_at)
    except Exception as exc:  # noqa: BLE001 - the copy cannot be read, so the whole verdict is unknown
        return LoadedSource(source=source, error=type(exc).__name__)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _create_json_source(connection: sqlite3.Connection, source: LoadedSource) -> None:
    document = source.document
    rows: list[object]
    values = _mapping(document)
    if values is not None and isinstance(values.get("rows"), list):
        rows = list(cast("list[object]", values["rows"]))
    elif isinstance(document, list):
        rows = list(cast("list[object]", document))
    else:
        rows = []
    table = _quote(source.source.name)
    _ = connection.execute(f"CREATE TABLE {table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.executemany(
        f"INSERT INTO {table} (j) VALUES (?)",  # noqa: S608 - quoted identifier
        [(json.dumps(row),) for row in rows],
    )
    doc_table = _quote(f"{source.source.name}_doc")
    _ = connection.execute(f"CREATE TABLE {doc_table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.execute(f"INSERT INTO {doc_table} (j) VALUES (?)", (json.dumps(document),))  # noqa: S608 - quoted identifier


def _read_only_authorizer(action: int, _arg1: str | None, _arg2: str | None, _db: str | None,
                          _source: str | None) -> int:
    denied = {
        sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE, sqlite3.SQLITE_DELETE,
        sqlite3.SQLITE_CREATE_INDEX, sqlite3.SQLITE_CREATE_TABLE, sqlite3.SQLITE_CREATE_TEMP_INDEX,
        sqlite3.SQLITE_CREATE_TEMP_TABLE, sqlite3.SQLITE_CREATE_TEMP_TRIGGER,
        sqlite3.SQLITE_CREATE_TEMP_VIEW, sqlite3.SQLITE_CREATE_TRIGGER, sqlite3.SQLITE_CREATE_VIEW,
        sqlite3.SQLITE_DROP_INDEX, sqlite3.SQLITE_DROP_TABLE, sqlite3.SQLITE_DROP_TEMP_INDEX,
        sqlite3.SQLITE_DROP_TEMP_TABLE, sqlite3.SQLITE_DROP_TEMP_TRIGGER, sqlite3.SQLITE_DROP_TEMP_VIEW,
        sqlite3.SQLITE_DROP_TRIGGER, sqlite3.SQLITE_DROP_VIEW, sqlite3.SQLITE_ALTER_TABLE,
        sqlite3.SQLITE_REINDEX, sqlite3.SQLITE_ANALYZE, sqlite3.SQLITE_ATTACH, sqlite3.SQLITE_DETACH,
    }
    return sqlite3.SQLITE_DENY if action in denied else sqlite3.SQLITE_OK


def _run_query(entry: Entry, sources: Sequence[LoadedSource], copies: Sequence[LoadedSource]) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(":memory:", uri=True)) as connection:
        for source in sources:
            if source.source.kind == "json" and source.document is not None:
                _create_json_source(connection, source)
        for copy in copies:
            if copy.path is None:
                continue
            alias = _quote("copy" if copy.source.name == "copy" else copy.source.name)
            uri = f"{copy.path.as_uri()}?mode=ro"
            _ = connection.execute(f"ATTACH DATABASE ? AS {alias}", (uri,))
        _ = connection.execute("PRAGMA query_only = ON")
        connection.set_authorizer(_read_only_authorizer)
        cursor = connection.execute(entry.sql)
        rows = cast("list[tuple[object, ...]]", cursor.fetchall())
        return rows


def _decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        try:
            return Decimal(str(value))
        except InvalidOperation:
            return None
    if isinstance(value, str):
        text = value.strip().replace(",", "")
        try:
            return Decimal(text)
        except InvalidOperation:
            return None
    return None


def _qualifier(text: str) -> tuple[str, str]:
    match = re.match(r"^(at least|at most|more than|less than|over|under|>=|<=|>|<|≥|≤)\s+", text, re.IGNORECASE)
    if match is None:
        return "", text
    word = match.group(1).lower()
    mapping = {">=": "at least", "≥": "at least", "<=": "at most", "≤": "at most",
               ">": "more than", "<": "less than"}
    return mapping.get(word, word), text[match.end():]


def _parse_shown(raw: str, unit: Unit) -> Parsed | None:
    qualifier, rest = _qualifier(raw.strip())
    if unit == "text":
        return Parsed(kind="text", text=raw.strip())
    if unit == "fraction":
        match = re.search(r"(-?[0-9][0-9,]*)\s*(?:/|\bof\b)\s*(-?[0-9][0-9,]*)", rest, re.IGNORECASE)
        if match is None:
            return None
        numerator = _decimal(match.group(1))
        denominator = _decimal(match.group(2))
        if numerator is None or denominator is None or denominator == 0:
            return None
        return Parsed(kind="fraction", numerator=numerator, denominator=denominator, qualifier=qualifier)
    match = re.search(r"([+-])?\s*\$?\s*([+-])?\s*([0-9][0-9,]*(?:\.[0-9]+)?)", rest)
    if match is None:
        return None
    sign = match.group(1) or match.group(2) or ""
    number = _decimal(match.group(3))
    if number is None:
        return None
    if sign == "-":
        number = -number
    return Parsed(kind="number", number=number, qualifier=qualifier)


def _parse_expected(value: object, unit: Unit, row: tuple[object, ...]) -> Parsed | None:
    if value is None:
        return None
    if unit == "text":
        return Parsed(kind="text", text=str(value))
    if unit == "fraction":
        if len(row) >= 2 and isinstance(row[0], (int, float, Decimal)) and isinstance(row[1], (int, float, Decimal)):
            numerator, denominator = _decimal(row[0]), _decimal(row[1])
            if numerator is not None and denominator not in (None, Decimal(0)):
                return Parsed(kind="fraction", numerator=numerator, denominator=denominator)
        if isinstance(value, str):
            shown = _parse_shown(value, "fraction")
            if shown is not None:
                return shown
            try:
                numerator_text, denominator_text = value.split("/", 1)
            except ValueError:
                return None
            numerator, denominator = _decimal(numerator_text), _decimal(denominator_text)
            if numerator is not None and denominator not in (None, Decimal(0)):
                return Parsed(kind="fraction", numerator=numerator, denominator=denominator)
            return None
        number = _decimal(value)
        return Parsed(kind="number", number=number) if number is not None else None
    number = _decimal(value)
    if number is None:
        shown = _parse_shown(str(value), unit)
        return shown
    return Parsed(kind="number", number=number)


def _rounded(expected: Parsed, unit: Unit) -> Parsed:
    if expected.kind != "number" or expected.number is None:
        return expected
    if unit == "usd":
        number = expected.number.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    elif unit == "pct":
        number = expected.number.quantize(Decimal("0.1"), rounding=ROUND_HALF_UP)
    else:
        number = expected.number
    return Parsed(kind="number", number=number, qualifier=expected.qualifier)


def _close(left: Decimal, right: Decimal, tolerance: Tolerance | None) -> bool:
    if left == right:
        return True
    if tolerance is None:
        return False
    allowed = tolerance.absolute + tolerance.relative * abs(left)
    return abs(left - right) <= allowed


def _same(expected: Parsed, shown: Parsed, unit: Unit, tolerance: Tolerance | None) -> bool:
    if unit == "text":
        return expected.text.strip() == shown.text.strip()
    if expected.kind == "fraction" and shown.kind == "fraction":
        if expected.numerator is None or expected.denominator is None:
            return False
        if shown.numerator is None or shown.denominator is None:
            return False
        if expected.numerator * shown.denominator == shown.numerator * expected.denominator:
            return True
        if tolerance is None:
            return False
        ratio = Decimal(expected.numerator) / Decimal(expected.denominator)
        shown_ratio = Decimal(shown.numerator) / Decimal(shown.denominator)
        return _close(ratio, shown_ratio, tolerance)
    if expected.kind == "number" and shown.kind == "fraction" and expected.number is not None:
        if shown.numerator is None or shown.denominator in (None, Decimal(0)):
            return False
        ratio = Decimal(shown.numerator) / Decimal(shown.denominator)
        return abs(ratio - expected.number) <= Decimal("0.0000001") or _close(expected.number, ratio, tolerance)
    if expected.kind != "number" or shown.kind != "number":
        return False
    if expected.number is None or shown.number is None:
        return False
    qualifier = shown.qualifier or expected.qualifier
    if qualifier in ("at least", ">="):
        return expected.number >= shown.number
    if qualifier in ("at most", "<="):
        return expected.number <= shown.number
    if qualifier in ("more than", ">"):
        return expected.number > shown.number
    if qualifier in ("less than", "<"):
        return expected.number < shown.number
    return _close(expected.number, shown.number, tolerance)


def _format_expected(parsed: Parsed, unit: Unit, raw: object) -> str:
    if unit == "text":
        return parsed.text
    if parsed.kind == "fraction" and parsed.numerator is not None and parsed.denominator is not None:
        return f"{parsed.numerator}/{parsed.denominator}"
    if parsed.number is None:
        return str(raw)
    number = parsed.number
    if unit == "usd":
        shown = f"-${abs(number)}" if number < 0 else f"${number}"
    elif unit == "pct":
        shown = f"{number}%"
    else:
        shown = str(number)
    raw_text = str(raw)
    if raw_text and raw_text not in shown:
        return f"{shown} ({raw_text})"
    return shown


def _source_names(entry: Entry) -> str:
    names = ", ".join(f"{source.name} ({source.key})" for source in entry.sources)
    if entry.source_label:
        return f"{entry.source_label}; {names}" if names else entry.source_label
    return names or "no source"


def _is_not_known(raw: str) -> bool:
    stripped = raw.strip().lower()
    return stripped in ("", "-", "–", "—") or "not known" in stripped or stripped == "unknown"


def _written_after(loaded: Sequence[LoadedSource], copied_at: datetime) -> bool:
    for source in loaded:
        if source.timestamps:
            if any(moment > copied_at for moment in source.timestamps):
                return True
        elif source.last_modified is not None and source.last_modified > copied_at:
            return True
    return False


def _previous_not_known(s3: _S3, bucket: str, check_id: str, entries: Sequence[Entry]) -> set[str]:
    key = rehearsal.namespaced_key(f"{CHECKS_PREFIX}{check_id}/latest.json", rehearsal.rehearsal_token())
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
        raw_body = response["Body"]
        body = raw_body if isinstance(raw_body, bytes) else cast("_Readable", raw_body).read()
        previous = _mapping(json.loads(body.decode("utf-8")))
    except Exception:  # noqa: BLE001 - no previous record means no persistent unknown yet
        return set()
    if previous is None:
        return set()
    found: set[str] = set()
    summary = _text(previous.get("summary"))
    lower_summary = summary.lower()
    has_unknown = any(marker in lower_summary for marker in ("not_known", "not known", "no row", "could not be read"))
    previous_findings: list[tuple[str, str]] = []
    findings = previous.get("findings")
    if isinstance(findings, list):
        for item in cast("list[object]", findings):
            values = _mapping(item)
            if values is not None:
                previous_findings.append((_text(values.get("key")), _text(values.get("detail")).lower()))
    for entry in entries:
        aliases = {
            entry.key, entry.label, f"{entry.page}: {entry.label}", f"{entry.page}:{entry.label}",
            f"{entry.page}/{entry.label}",
        }
        aliases.discard("")
        if has_unknown and any(alias in summary for alias in aliases):
            found.add(entry.key)
            continue
        for item_key, detail in previous_findings:
            if item_key in aliases and (
                any(marker in detail for marker in ("not_known", "not known", "no row", "could not be read"))
                or "expected" not in detail
            ):
                found.add(entry.key)
                break
    return found


def _measure(options: Options, now: datetime) -> tuple[list[Measurement], str, str]:
    boto3 = importlib.import_module("boto3")
    s3 = cast("_S3", cast("_Boto3", boto3).client("s3"))
    fatal = ""
    entries: list[Entry] = []
    try:
        document = cast("object", json.loads(options.figures.read_text(encoding="utf-8")))
        entries = _entries(document, options.bucket)
    except Exception as exc:  # noqa: BLE001 - unreadable figures cannot measure any figure
        fatal = f"figures could not be read: {failure_location(exc)}"
    tiles: dict[str, dict[str, str]] = {}
    if not fatal:
        try:
            index = _read_text(options.pages)
            slugs = [line.strip() for line in index.splitlines() if line.strip()]
            if not slugs:
                raise ValueError("page index has no slugs")
            for slug in slugs:
                tiles[slug] = _parse_tiles(_read_text(_page_url(options.pages, slug)))
        except Exception as exc:  # noqa: BLE001 - page index or page text unreadable is unknown
            fatal = f"page index could not be read: {failure_location(exc)}"
    loaded: dict[Source, LoadedSource] = {}
    with tempfile.TemporaryDirectory() as folder:
        if not fatal:
            needed: set[Source] = {source for entry in entries for source in entry.sources}
            for source in sorted(needed, key=lambda item: (item.kind, item.name, item.key)):
                if source.kind == "json":
                    loaded[source] = _load_json(source, s3)
                else:
                    loaded[source] = _load_copy(source, s3, Path(folder))
            for source in needed:
                if source.kind == "copy" and loaded[source].error:
                    fatal = f"copy {source.key} could not be read: {loaded[source].error}"
                    break
        if fatal:
            state = "unknown"
            results = [
                Measurement(key=key, state=state, detail=fatal, observed_at=now, max_age=MAX_AGE, final_at=now)
                for key in MEASUREMENTS
            ]
            for entry in entries:
                results.append(Measurement(
                    key=entry.key, state="ok", detail="not checked", observed_at=now, max_age=MAX_AGE, final_at=now,
                ))
            return results, fatal, "unknown"

        previous = _previous_not_known(s3, options.bucket, options.check_id, entries)
        all_copies = [
            item for item in loaded.values() if item.source.kind == "copy" and item.copied_at is not None
        ]
        outcomes: list[Outcome] = []
        checked = mismatches = moved = not_known = 0
        for entry in entries:
            checked += 1
            page_tiles = tiles.get(entry.page)
            if page_tiles is None:
                outcomes.append(Outcome(entry, "no_tile", f"{entry.page}: no page or no tile {entry.label!r}", True))
                continue
            if entry.label not in page_tiles:
                outcomes.append(Outcome(entry, "no_tile", f"{entry.page}: no tile labelled {entry.label!r}", True))
                continue
            shown_raw = page_tiles[entry.label]
            entry_loaded = [loaded[source] for source in entry.sources]
            unreadable = [item for item in entry_loaded if item.source.kind == "json" and item.error]
            if unreadable:
                not_known += 1
                names = ", ".join(f"{item.source.name} ({item.source.key}): {item.error}" for item in unreadable)
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: source could not be read: {names}", True,
                ))
                continue
            copies = all_copies
            json_sources = [item for item in entry_loaded if item.source.kind == "json"]
            copy_times = [item.copied_at for item in copies if item.copied_at is not None]
            copied_at = min(copy_times) if copy_times else None
            if copies and copied_at is not None and _written_after(json_sources, copied_at):
                moved += 1
                outcomes.append(Outcome(
                    entry, "moved",
                    f"{entry.page} {entry.label}: moved; source changed after copy of {copied_at.isoformat()}",
                ))
                continue
            if _is_not_known(shown_raw):
                not_known += 1
                finding = entry.key in previous
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: page shows {shown_raw!r}", finding,
                ))
                continue
            try:
                rows = _run_query(entry, json_sources, copies)
            except Exception as exc:  # noqa: BLE001 - a refused or broken query is never a match
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: query refused or failed: {type(exc).__name__}; "
                    f"source {_source_names(entry)}",
                    True,
                ))
                continue
            if not rows:
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: sql returned no row; source {_source_names(entry)}",
                    True,
                ))
                continue
            row = rows[0]
            expected_value = row[0] if row else None
            expected = _parse_expected(expected_value, entry.unit, row)
            if expected is None:
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: expected value could not be read; "
                    f"source {_source_names(entry)}",
                    True,
                ))
                continue
            expected = _rounded(expected, entry.unit)
            shown = _parse_shown(shown_raw, entry.unit)
            if shown is None:
                mismatches += 1
                outcomes.append(Outcome(
                    entry, "mismatch",
                    f"{entry.page} {entry.label}: shown {shown_raw}; expected {_format_expected(expected, entry.unit, expected_value)}; "
                    f"source {_source_names(entry)}",
                    True,
                ))
                continue
            if _same(expected, shown, entry.unit, entry.tolerance):
                outcomes.append(Outcome(
                    entry, "match",
                    f"{entry.page} {entry.label}: shown {shown_raw} matches {_format_expected(expected, entry.unit, expected_value)}",
                ))
            else:
                mismatches += 1
                outcomes.append(Outcome(
                    entry, "mismatch",
                    f"{entry.page} {entry.label}: shown {shown_raw}; expected "
                    f"{_format_expected(expected, entry.unit, expected_value)}; source {_source_names(entry)}",
                    True,
                ))

        results: list[Measurement] = [
            Measurement(key="figures_checked", state="ok", detail=f"{checked} figures checked",
                        observed_at=now, max_age=MAX_AGE, final_at=now, value=float(checked)),
            Measurement(key="mismatches", state="ok", detail=f"{mismatches} mismatches",
                        observed_at=now, max_age=MAX_AGE, final_at=now, value=float(mismatches)),
            Measurement(key="moved", state="ok", detail=f"{moved} moved",
                        observed_at=now, max_age=MAX_AGE, final_at=now, value=float(moved)),
            Measurement(key="not_known", state="ok", detail=f"{not_known} not known",
                        observed_at=now, max_age=MAX_AGE, final_at=now, value=float(not_known)),
        ]
        for outcome in outcomes:
            if outcome.finding:
                results.append(Measurement(
                    key=outcome.entry.key, state="attention", detail=outcome.detail,
                    observed_at=now, max_age=MAX_AGE, final_at=now,
                ))
            else:
                results.append(Measurement(
                    key=outcome.entry.key, state="ok", detail=outcome.detail,
                    observed_at=now, max_age=MAX_AGE, final_at=now,
                ))
        detail = (f"{checked} checked: {mismatches} mismatches, {moved} moved, {not_known} not known; "
                  + "; ".join(f"{item.entry.key} {item.outcome}" for item in outcomes))
        state = "attention" if any(item.finding for item in outcomes) else "ok"
        return results, detail, state


def measure(options: Options, now: datetime) -> list[Measurement]:
    return _measure(options, now)[0]


def _figure_keys(path: Path, bucket: str) -> tuple[str, ...]:
    try:
        document = cast("object", json.loads(path.read_text(encoding="utf-8")))
        entries = _entries(document, bucket)
    except Exception:  # noqa: BLE001 - measure reports the unreadable file as unknown
        return MEASUREMENTS
    return (*MEASUREMENTS, *(entry.key for entry in entries))


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.console_figures", description=__doc__,
                                     allow_abbrev=False,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    _ = parser.add_argument("--figures", type=Path, required=True, help="JSON file describing each figure")
    _ = parser.add_argument("--pages", required=True, help="URL of the page index, one slug per line")
    _ = parser.add_argument("--bucket", required=True, help="S3 bucket of the sources and check record")
    _ = parser.add_argument("--check-id", default=COMPONENT, type=argument_pattern(r"[A-Za-z0-9._-]+", "a check id"),
                            help="default %(default)s")
    _ = parser.add_argument("--cadence-minutes", type=int, default=1440,
                            help="minutes between scheduled runs; default %(default)s")
    _ = parser.add_argument("--grace-minutes", type=int, default=120,
                            help="minutes a run may be late; default %(default)s")
    _ = parser.add_argument("--publish", action="store_true", help="store and publish; only the scheduled unit does")
    args = parser.parse_args(argv)
    figures = cast("Path", args.figures)
    pages = cast(str, args.pages)
    bucket = cast(str, args.bucket)
    check_id = cast(str, args.check_id)
    publish = cast(bool, args.publish)
    options = Options(figures=figures, pages=pages, bucket=bucket, check_id=check_id, publish=publish)
    now = datetime.now(timezone.utc)
    logged: dict[str, str] = {}

    def measured() -> list[Measurement]:
        results, detail, state = _measure(options, now)
        logged["detail"] = detail
        logged["state"] = state
        return results

    code = run_check(
        check_id, measured, label="Console figures", expected=_figure_keys(figures, bucket),
        bucket=bucket, cadence_minutes=cast(int, args.cadence_minutes),
        grace_minutes=cast(int, args.grace_minutes), publish=publish,
    )
    step_log(check_id, "figures", uuid4().hex, state=logged.get("state", "unknown"),
             detail=logged.get("detail", ""))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
