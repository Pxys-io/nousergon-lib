"""Compare every figure shown on a console page with the source query behind it.

    python -m nousergon_lib.console_figures --figures FILE --pages URL --bucket BUCKET --check-id ID
        --cadence-minutes N --grace-minutes N [--publish]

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
``moved`` and ``not_known``, plus one finding per mismatch, per missing tile, per failed expected
query or unreadable expected value, and per persistent unknown. A query that tries to write,
including ``delete`` or ``attach``, is refused before it runs because the connection is read-only.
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
from nousergon_lib.fleet_check_result import failure_location, key_for
from nousergon_lib.run_check import Measurement, add_arguments, run_check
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


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    found: dict[str, object] = {}
    for key, value in pairs:
        if key in found:
            raise ValueError(f"duplicate key {key!r}")
        found[key] = value
    return found


def _reject_constant(value: str) -> object:
    raise ValueError(f"invalid JSON constant {value!r}")


def _loads_strict(text: str) -> object:
    return cast("object", json.loads(
        text, object_pairs_hook=_reject_duplicate_keys, parse_constant=_reject_constant,
    ))


def _first_text(values: dict[str, object], *names: str) -> str:
    for name in names:
        found = _text(values.get(name))
        if found:
            return found
    return ""


def _unit_name(value: object) -> Unit | None:
    name = _text(value).strip().lower()
    if name in ("usd", "dollars", "dollar", "money", "currency", "$"):
        return "usd"
    if name in ("pct", "percent", "percentage", "%"):
        return "pct"
    if name in ("count", "number", "integer", "int", "bytes", "size", "memory", "storage"):
        return "count"
    if name in ("fraction", "ratio"):
        return "fraction"
    if name in ("text", "string", "label"):
        return "text"
    return None


def _normalise_unit(value: object) -> Unit:
    if value is None:
        return "text"
    if not isinstance(value, str):
        raise ValueError("unit must be text")
    name = value.strip().lower()
    if not name:
        return "text"
    found = _unit_name(name)
    if found is None:
        raise ValueError(f"unknown unit {name!r}")
    return found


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


_WRITE_TIME_KEYS = (
    "generated_utc", "written_utc", "updated_utc", "timestamp",
    "generated_at", "written_at", "updated_at",
)


def _write_times(document: object, last_modified: datetime | None) -> tuple[datetime, ...]:
    found: list[datetime] = []
    values = _mapping(document)
    if values is not None:
        for name in _WRITE_TIME_KEYS:
            moment = _parse_iso(values.get(name))
            if moment is not None:
                found.append(moment)
    if found:
        return tuple(found)
    return (last_modified,) if last_modified is not None else ()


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
                name, spec = item, item
            else:
                values = _mapping(item)
                if values is None:
                    raise ValueError(f"source {position} is not an object or name")
                name = _first_text(values, "name", "id", "source") or f"source{position}"
                spec = values
            if name in found:
                raise ValueError(f"source {name} named more than once")
            found[name] = spec
        return found
    if isinstance(value, str) and value:
        return {value: value}
    if value is None:
        return {}
    raise ValueError("sources must be a list, object or name")


def _entry_sources(raw_entry: dict[str, object], root: dict[str, object], bucket: str) -> tuple[Source, ...]:
    raw = raw_entry.get("sources")
    if raw is None:
        raw = raw_entry.get("inputs")
    if raw is None:
        raw = raw_entry.get("source")
    specs: dict[str, object] = {}
    if isinstance(raw, list):
        for position, item in enumerate(cast("list[object]", raw), start=1):
            if isinstance(item, str):
                name, spec = item, root.get(item, item)
            else:
                values = _mapping(item)
                if values is None:
                    raise ValueError(f"source {position} is not an object or name")
                name = _first_text(values, "name", "id", "source") or _first_text(values, "key")
                if not name:
                    raise ValueError(f"source {position} has no name")
                spec = root[name] if name in root and len(values) == 1 else values
            if name in specs:
                raise ValueError(f"source {name} named more than once")
            specs[name] = spec
    elif isinstance(raw, dict):
        for name, item in cast("dict[object, object]", raw).items():
            label = str(name)
            if isinstance(item, str) and item in root:
                specs[label] = root[item]
            else:
                specs[label] = item
    elif isinstance(raw, str):
        specs[raw] = root.get(raw, raw)
    elif raw is None:
        specs = dict(root)
    else:
        raise ValueError("sources must be a list, object or name")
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
                entries: list[object] = []
                for key, item in cast("dict[object, object]", found).items():
                    mapped = _mapping(item)
                    if mapped is None:
                        raise ValueError(f"figure {key} is not an object")
                    entries.append({"id": key, **mapped})
                return entries
            raise ValueError(f"{name} must be a list or an object")
    if "sql" in values:
        return [values]
    if values and all(_mapping(item) is not None for item in values.values()):
        return [
            {"id": key, **cast("dict[str, object]", item)}
            for key, item in cast("dict[object, object]", values).items()
        ]
    if not values:
        return []
    raise ValueError("figures file has no scripts, figures, entries or tiles")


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
    used: set[str] = set(MEASUREMENTS)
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


def _parse_tiles(text: str) -> dict[str, list[str]]:
    tiles: dict[str, list[str]] = {}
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
                tiles.setdefault(label, []).append(value)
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
        document = _loads_strict(data.decode("utf-8"))
        return LoadedSource(source=source, document=document, last_modified=modified,
                            timestamps=_write_times(document, modified))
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
    rows: list[object] | None = None
    values = _mapping(document)
    if values is not None:
        if isinstance(values.get("rows"), list):
            rows = list(cast("list[object]", values["rows"]))
    elif isinstance(document, list):
        rows = list(cast("list[object]", document))
    doc_table = _quote(f"{source.source.name}_doc")
    _ = connection.execute(f"CREATE TABLE {doc_table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.execute(f"INSERT INTO {doc_table} (j) VALUES (?)", (json.dumps(document),))  # noqa: S608 - quoted identifier
    if rows is None:
        return
    table = _quote(source.source.name)
    _ = connection.execute(f"CREATE TABLE {table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.executemany(
        f"INSERT INTO {table} (j) VALUES (?)",  # noqa: S608 - quoted identifier
        [(json.dumps(row),) for row in rows],
    )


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
    if action == sqlite3.SQLITE_UPDATE and _arg1 == "sqlite_master":
        return sqlite3.SQLITE_OK  # read-only virtual tables (json_each, json_tree) initialise themselves
    return sqlite3.SQLITE_DENY if action in denied else sqlite3.SQLITE_OK


def _run_query(entry: Entry, sources: Sequence[LoadedSource], copies: Sequence[LoadedSource]) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(":memory:", uri=True)) as connection:
        for source in sources:
            if source.source.kind == "json" and source.document is not None:
                _create_json_source(connection, source)
        for copy in copies:
            if copy.path is None:
                continue
            alias = _quote(copy.source.name)
            uri = f"{copy.path.as_uri()}?mode=ro"
            _ = connection.execute(f"ATTACH DATABASE ? AS {alias}", (uri,))
        _ = connection.execute("PRAGMA query_only = ON")
        connection.set_authorizer(_read_only_authorizer)
        cursor = connection.execute(entry.sql)
        rows = cast("list[tuple[object, ...]]", cursor.fetchall())
        return rows


_NUMBER = r"(?:[0-9]{1,3}(?:,[0-9]{3})+|[0-9]+)(?:\.[0-9]+)?"


def _decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            return None
    elif isinstance(value, str):
        text = value.strip()
        if re.fullmatch(
            rf"[+-]?(?:{_NUMBER}|\.[0-9]+)", text,
        ) is None:
            return None
        try:
            number = Decimal(text.replace(",", ""))
        except InvalidOperation:
            return None
    else:
        return None
    return number if number.is_finite() else None


def _qualifier(text: str) -> tuple[str, str]:
    match = re.match(r"^(at least|at most|more than|less than|over|under|>=|<=|>|<|≥|≤)\s+", text, re.IGNORECASE)
    if match is None:
        return "", text
    word = match.group(1).lower()
    mapping = {">=": "at least", "≥": "at least", "<=": "at most", "≤": "at most",
               ">": "more than", "<": "less than", "over": "more than", "under": "less than"}
    return mapping.get(word, word), text[match.end():]


def _parse_shown(raw: str, unit: Unit) -> Parsed | None:
    qualifier, rest = _qualifier(raw.strip())
    rest = rest.strip()
    if unit == "text":
        return Parsed(kind="text", text=raw.strip())
    if unit == "fraction":
        match = re.fullmatch(
            rf"(?P<num>[+-]?{_NUMBER})\s*(?:/|\bof\b)\s*(?P<den>{_NUMBER})", rest, re.IGNORECASE,
        )
        if match is None:
            return None
        numerator = _decimal(match.group("num"))
        denominator = _decimal(match.group("den"))
        if numerator is None or denominator is None or denominator == 0:
            return None
        return Parsed(kind="fraction", numerator=numerator, denominator=denominator, qualifier=qualifier)
    if unit == "usd":
        match = re.fullmatch(
            rf"(?P<first>[+-])?\s*\$\s*(?P<second>[+-])?\s*(?P<num>{_NUMBER})", rest,
        )
        if match is None or (match.group("first") and match.group("second")):
            return None
        sign = match.group("first") or match.group("second") or ""
        number = _decimal(match.group("num"))
        if number is None:
            return None
        return Parsed(kind="number", number=-number if sign == "-" else number, qualifier=qualifier)
    if unit == "pct":
        match = re.fullmatch(rf"(?P<sign>[+-])?\s*(?P<num>{_NUMBER})\s*%", rest)
        if match is None:
            return None
        number = _decimal(match.group("num"))
        if number is None:
            return None
        return Parsed(kind="number", number=-number if match.group("sign") == "-" else number, qualifier=qualifier)
    if unit == "count":
        match = re.fullmatch(
            rf"(?P<sign>[+-])?\s*(?P<num>{_NUMBER})(?:\s+[A-Za-z][A-Za-z0-9/_-]*)?", rest,
        )
        if match is None:
            return None
        number = _decimal(match.group("num"))
        if number is None:
            return None
        return Parsed(kind="number", number=-number if match.group("sign") == "-" else number, qualifier=qualifier)
    return None


def _parse_expected(value: object, unit: Unit, row: tuple[object, ...]) -> Parsed | None:
    if value is None:
        return None
    if unit == "text":
        return Parsed(kind="text", text=str(value))
    if unit == "fraction":
        if len(row) >= 2:
            numerator, denominator = _decimal(row[0]), _decimal(row[1])
            if numerator is not None and denominator not in (None, Decimal(0)):
                return Parsed(kind="fraction", numerator=numerator, denominator=denominator)
        if isinstance(value, str):
            shown = _parse_shown(value, "fraction")
            if shown is not None:
                return shown
        number = _decimal(value)
        return Parsed(kind="number", number=number) if number is not None else None
    number = _decimal(value)
    if number is not None:
        return Parsed(kind="number", number=number)
    if isinstance(value, str):
        return _parse_shown(value, unit)
    return None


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


def _format_parsed(parsed: Parsed, unit: Unit) -> str:
    if unit == "text":
        base = parsed.text
    elif parsed.kind == "fraction" and parsed.numerator is not None and parsed.denominator is not None:
        base = f"{parsed.numerator}/{parsed.denominator}"
    elif parsed.number is None:
        base = "unreadable"
    else:
        number = parsed.number
        if unit == "usd":
            base = f"-${abs(number)}" if number < 0 else f"${number}"
        elif unit == "pct":
            base = f"{number}%"
        else:
            base = str(number)
    if parsed.qualifier and unit != "text":
        return f"{parsed.qualifier} {base}"
    return base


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
        if any(moment > copied_at for moment in source.timestamps):
            return True
        if not source.timestamps and source.last_modified is not None and source.last_modified > copied_at:
            return True
    return False


def _is_missing_object(exc: BaseException) -> bool:
    if isinstance(exc, (KeyError, FileNotFoundError)):
        return True
    response = _mapping(getattr(exc, "response", None))
    if response is None:
        return False
    error = _mapping(response.get("Error"))
    if error is not None and _text(error.get("Code")) in ("NoSuchKey", "404", "NotFound"):
        return True
    metadata = _mapping(response.get("ResponseMetadata"))
    return metadata is not None and metadata.get("HTTPStatusCode") == 404


def _read_s3_json(s3: _S3, bucket: str, key: str) -> object | None:
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except Exception as exc:  # noqa: BLE001 - only a missing key means no previous record
        if _is_missing_object(exc):
            return None
        raise
    raw_body = response["Body"]
    if isinstance(raw_body, (bytes, bytearray)):
        text = raw_body.decode("utf-8")
    else:
        text = cast("_Readable", raw_body).read().decode("utf-8")
    return _loads_strict(text)


def _unknown_state_key(check_id: str) -> str:
    base = key_for(check_id).removesuffix("latest.json")
    return rehearsal.namespaced_key(f"{base}not_known.json", rehearsal.rehearsal_token())


def _previous_not_known(s3: _S3, bucket: str, check_id: str) -> set[str]:
    latest = rehearsal.namespaced_key(key_for(check_id), rehearsal.rehearsal_token())
    record = _read_s3_json(s3, bucket, latest)
    if record is None:
        return set()
    previous = _mapping(record)
    if previous is None:
        raise ValueError("previous record is not an object")
    found: set[str] = set()
    findings = previous.get("findings")
    if findings is not None:
        if not isinstance(findings, list):
            raise ValueError("previous findings is not a list")
        for item in cast("list[object]", findings):
            values = _mapping(item)
            if values is None:
                raise ValueError("previous finding is not an object")
            key = _text(values.get("key"))
            detail = _text(values.get("detail"))
            if key and detail.startswith("not_known "):
                found.add(key)
    state = _read_s3_json(s3, bucket, _unknown_state_key(check_id))
    if state is not None:
        values = _mapping(state)
        if values is None:
            raise ValueError("previous unknown state is not an object")
        keys = values.get("not_known")
        if not isinstance(keys, list):
            raise ValueError("previous unknown state has no list")
        for key in cast("list[object]", keys):
            if not isinstance(key, str):
                raise ValueError("previous unknown key is not text")
            found.add(key)
    return found


def _write_unknowns(s3: _S3, bucket: str, check_id: str, keys: Sequence[str]) -> None:
    body = json.dumps({"not_known": sorted(keys)}).encode()
    _ = s3.put_object(Bucket=bucket, Key=_unknown_state_key(check_id), Body=body,
                      ContentType="application/json")


def _measure(options: Options, now: datetime) -> tuple[list[Measurement], str, str, set[str]]:
    boto3 = importlib.import_module("boto3")
    s3 = cast("_S3", cast("_Boto3", boto3).client("s3"))
    fatal = ""
    entries: list[Entry] = []
    try:
        document = _loads_strict(options.figures.read_text(encoding="utf-8"))
        entries = _entries(document, options.bucket)
    except Exception as exc:  # noqa: BLE001 - unreadable figures cannot measure any figure
        fatal = f"figures could not be read: {failure_location(exc)}"
    tiles: dict[str, dict[str, list[str]]] = {}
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

    def unknown_results(detail: str) -> tuple[list[Measurement], str, str, set[str]]:
        results = [
            Measurement(key=key, state="unknown", detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now)
            for key in MEASUREMENTS
        ]
        for entry in entries:
            results.append(Measurement(
                key=entry.key, state="unknown", detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now,
            ))
        return results, detail, "unknown", set()

    loaded: dict[Source, LoadedSource] = {}
    previous: set[str] = set()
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
        if not fatal:
            try:
                previous = _previous_not_known(s3, options.bucket, options.check_id)
            except Exception as exc:  # noqa: BLE001 - previous state unreadable must not become ok
                fatal = f"previous record could not be read: {failure_location(exc)}"
        if fatal:
            return unknown_results(fatal)

        outcomes: list[Outcome] = []
        checked = mismatches = moved = not_known = 0
        for entry in entries:
            checked += 1
            page_tiles = tiles.get(entry.page)
            if page_tiles is None:
                outcomes.append(Outcome(
                    entry, "no_tile", f"no_tile {entry.page}: no page or no tile {entry.label!r}", True,
                ))
                continue
            values = page_tiles.get(entry.label)
            if not values:
                outcomes.append(Outcome(
                    entry, "no_tile", f"no_tile {entry.page}: no tile labelled {entry.label!r}", True,
                ))
                continue
            if len(values) != 1:
                outcomes.append(Outcome(
                    entry, "no_tile",
                    f"no_tile {entry.page}: ambiguous duplicate tile label {entry.label!r}", True,
                ))
                continue
            shown_raw = values[0]
            entry_loaded = [loaded[source] for source in entry.sources]
            unreadable = [item for item in entry_loaded if item.source.kind == "json" and item.error]
            if unreadable:
                not_known += 1
                names = ", ".join(f"{item.source.name} ({item.source.key}): {item.error}" for item in unreadable)
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: source could not be read: {names}",
                    entry.key in previous,
                ))
                continue
            copies = [
                item for item in entry_loaded
                if item.source.kind == "copy" and item.copied_at is not None
            ]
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
            try:
                rows = _run_query(entry, json_sources, copies)
            except Exception as exc:  # noqa: BLE001 - a refused or broken query is never a match
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"expected not known {entry.page} {entry.label}: query refused or failed: "
                    f"{type(exc).__name__}; source {_source_names(entry)}",
                    True,
                ))
                continue
            if not rows:
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"expected not known {entry.page} {entry.label}: sql returned no row; "
                    f"source {_source_names(entry)}",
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
                    f"expected not known {entry.page} {entry.label}: expected value could not be read; "
                    f"source {_source_names(entry)}",
                    True,
                ))
                continue
            if _is_not_known(shown_raw):
                not_known += 1
                outcomes.append(Outcome(
                    entry, "not_known",
                    f"not_known {entry.page} {entry.label}: page shows no value",
                    entry.key in previous,
                ))
                continue
            expected = _rounded(expected, entry.unit)
            expected_text = _format_parsed(expected, entry.unit)
            shown = _parse_shown(shown_raw, entry.unit)
            if shown is None:
                mismatches += 1
                outcomes.append(Outcome(
                    entry, "mismatch",
                    f"{entry.page} {entry.label}: shown value could not be parsed; expected {expected_text}; "
                    f"source {_source_names(entry)}",
                    True,
                ))
                continue
            shown_text = _format_parsed(shown, entry.unit)
            if _same(expected, shown, entry.unit, entry.tolerance):
                outcomes.append(Outcome(
                    entry, "match",
                    f"{entry.page} {entry.label}: shown {shown_text} matches {expected_text}",
                ))
            else:
                mismatches += 1
                outcomes.append(Outcome(
                    entry, "mismatch",
                    f"{entry.page} {entry.label}: shown {shown_text}; expected {expected_text}; "
                    f"source {_source_names(entry)}",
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
        unknowns = {item.entry.key for item in outcomes if item.outcome == "not_known"}
        return results, detail, state, unknowns


def measure(options: Options, now: datetime) -> list[Measurement]:
    return _measure(options, now)[0]


def _figure_keys(path: Path, bucket: str) -> tuple[str, ...]:
    try:
        document = _loads_strict(path.read_text(encoding="utf-8"))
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
    add_arguments(parser, check_id=COMPONENT)
    args = parser.parse_args(argv)
    figures = cast("Path", args.figures)
    pages = cast(str, args.pages)
    bucket = cast(str, args.bucket)
    check_id = cast(str, args.check_id)
    publish = cast(bool, args.publish)
    options = Options(figures=figures, pages=pages, bucket=bucket, check_id=check_id, publish=publish)
    now = datetime.now(timezone.utc)
    logged: dict[str, str] = {}
    unknown_keys: set[str] = set()

    def measured() -> list[Measurement]:
        nonlocal unknown_keys
        results, detail, state, unknown_keys = _measure(options, now)
        logged["detail"] = detail
        logged["state"] = state
        return results

    def published() -> None:
        boto3 = importlib.import_module("boto3")
        s3 = cast("_S3", cast("_Boto3", boto3).client("s3"))
        _write_unknowns(s3, bucket, check_id, sorted(unknown_keys))

    code = run_check(
        check_id, measured, label="Console figures", expected=_figure_keys(figures, bucket),
        bucket=bucket, cadence_minutes=cast(int, args.cadence_minutes),
        grace_minutes=cast(int, args.grace_minutes), publish=publish,
        on_published=published if publish else None,
    )
    step_log(check_id, "figures", uuid4().hex, state=logged.get("state", "unknown"),
             detail=logged.get("detail", ""))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
