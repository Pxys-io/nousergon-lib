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
is everything before the ``: `` that precedes the value, so labels and values may contain colons.

``run_check`` publishes one verdict with measurements ``figures_checked``, ``mismatches``,
``moved`` and ``not_known``, plus one finding per mismatch, per missing tile, per failed expected
query or unreadable expected value, and per persistent unknown. A query that tries to write,
including ``delete``, ``attach`` or ``pragma``, is refused before it runs because the connection is
read-only and its authorizer allows only reads. Run it daily with ``--publish`` so a page that stays
unknown becomes a finding.
"""

from __future__ import annotations

import importlib
import json
import re
import sqlite3
import tempfile
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Literal, Protocol, cast
from urllib.parse import unquote, urlparse
from uuid import uuid4

from krepis.http_retry import request_with_retry
from krepis.rehearsal import namespaced_key, rehearsal_token
from krepis.safe_arguments import ArgumentParser
from krepis.strict_config import json_document

from nousergon_lib.costs.ledger.cur import S3Client, read_json_strict
from nousergon_lib.fleet_check_result import failure_location, key_for
from nousergon_lib.run_check import Measurement, add_arguments, run_check
from nousergon_lib.step_log import step_log

COMPONENT = "console-figures"
MAX_AGE = timedelta(hours=2)
MAX_COPY_AGE = timedelta(days=2)
CLOCK_SKEW = timedelta(minutes=5)
MEASUREMENTS = ("figures_checked", "mismatches", "moved", "not_known")
RESERVED_KEYS = frozenset((*MEASUREMENTS, "day"))
UNITS = ("usd", "pct", "count", "fraction", "text")

Unit = Literal["usd", "pct", "count", "fraction", "text"]
Kind = Literal["json", "copy"]
State = Literal["ok", "attention", "unknown"]
TileState = Literal["found", "missing", "ambiguous"]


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
    bucket: str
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
    tolerance: Tolerance | None = None


@dataclass
class LoadedSource:
    source: Source
    document: object | None = None
    last_modified: datetime | None = None
    write_times: tuple[datetime, ...] = ()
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
    detail: str
    state: State
    value: float | None = None


def _mapping(value: object) -> dict[str, object] | None:
    if isinstance(value, dict):
        return cast("dict[str, object]", value)
    return None


def _text(value: object) -> str:
    return value if isinstance(value, str) else ""


def _first_text(values: dict[str, object], *names: str) -> str:
    for name in names:
        found = _text(values.get(name))
        if found:
            return found
    return ""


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


def _finite_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float, Decimal)):
        try:
            number = Decimal(str(value))
        except InvalidOperation:
            return None
    elif isinstance(value, str):
        text = value.strip()
        if not text or re.fullmatch(r"[+-]?(?:[0-9]+(?:\.[0-9]+)?|\.[0-9]+)", text) is None:
            return None
        try:
            number = Decimal(text)
        except InvalidOperation:
            return None
    else:
        return None
    return number if number.is_finite() else None


def _source(name: str, raw: object, default_bucket: str) -> Source:
    if not name.strip():
        raise ValueError("a source needs a name")
    bucket = default_bucket
    local: Path | None = None
    kind_name = ""
    key = ""
    if isinstance(raw, str):
        key = raw
    else:
        values = _mapping(raw)
        if values is None:
            raise ValueError("a source must be a key or an object")
        key = _first_text(values, "key", "path", "url", "uri", "s3", "object", "file", "s3_key", "object_key")
        if "bucket" in values:
            if not isinstance(values["bucket"], str) or not values["bucket"].strip():
                raise ValueError("a source bucket must be text")
            bucket = values["bucket"].strip()
        kind_name = (_first_text(values, "kind", "type", "format") or "").strip().lower()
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
    elif kind_name:
        raise ValueError("unknown source kind")
    else:
        kind = "copy" if name == "copy" or key.endswith((".sqlite", ".sqlite3")) else "json"
    if not key and local is None:
        raise ValueError("a source needs a key")
    return Source(name=name, key=key, kind=kind, bucket=bucket, local=local)


def _source_specs(value: object) -> dict[str, object]:
    found: dict[str, object] = {}
    if isinstance(value, dict):
        for raw_name, spec in cast("dict[object, object]", value).items():
            if not isinstance(raw_name, str) or not raw_name.strip():
                raise ValueError("a source name must be text")
            found[raw_name] = spec
        return found
    if isinstance(value, list):
        for position, item in enumerate(cast("list[object]", value), start=1):
            if isinstance(item, str):
                name, spec = item, item
            else:
                values = _mapping(item)
                if values is None:
                    raise ValueError(f"source {position} is not a name or object")
                name = _first_text(values, "name", "id", "source")
                spec = values
            if not name:
                raise ValueError(f"source {position} has no name")
            if name in found:
                raise ValueError("a source is named more than once")
            found[name] = spec
        return found
    if isinstance(value, str) and value:
        return {value: value}
    raise ValueError("sources must be a list or object")


def _entry_sources(
    raw_entry: dict[str, object], root_sources: dict[str, object], bucket: str
) -> tuple[Source, ...]:
    if "sources" in raw_entry:
        raw = raw_entry["sources"]
    elif "inputs" in raw_entry:
        raw = raw_entry["inputs"]
    elif "source" in raw_entry:
        raw = raw_entry["source"]
    else:
        raw = None
        specs = dict(root_sources)
        return tuple(_source(name, spec, bucket) for name, spec in sorted(specs.items()))
    specs: dict[str, object] = {}
    if isinstance(raw, str):
        specs[raw] = root_sources.get(raw, raw)
    elif isinstance(raw, list):
        for position, item in enumerate(cast("list[object]", raw), start=1):
            if isinstance(item, str):
                name, spec = item, root_sources.get(item, item)
            else:
                values = _mapping(item)
                if values is None:
                    raise ValueError(f"entry source {position} is not a name or object")
                name = _first_text(values, "name", "id", "source") or _first_text(values, "key")
                if not name:
                    raise ValueError(f"entry source {position} has no name")
                only_name = len(values) == 1 and next(iter(values)) in ("name", "id", "source")
                spec = root_sources[name] if name in root_sources and only_name else values
            if name in specs:
                raise ValueError("an entry source is named more than once")
            specs[name] = spec
    elif isinstance(raw, dict):
        for raw_name, item in cast("dict[object, object]", raw).items():
            if not isinstance(raw_name, str) or not raw_name.strip():
                raise ValueError("an entry source name must be text")
            if raw_name in specs:
                raise ValueError("an entry source is named more than once")
            specs[raw_name] = root_sources[item] if isinstance(item, str) and item in root_sources else item
    else:
        raise ValueError("entry sources must be a list, object or name")
    return tuple(_source(name, spec, bucket) for name, spec in sorted(specs.items()))


def _tolerance(value: object) -> Tolerance | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValueError("tolerance must be a number or object")
    if isinstance(value, (int, float, Decimal, str)):
        absolute = _finite_decimal(value)
        if absolute is None or absolute < 0:
            raise ValueError("tolerance must be non-negative")
        return Tolerance(absolute=absolute)
    values = _mapping(value)
    if values is None:
        raise ValueError("tolerance must be a number or object")
    allowed = {"abs", "absolute", "rel", "relative"}
    if any(key not in allowed for key in values):
        raise ValueError("unknown tolerance field")
    absolute_value = values.get("abs", values.get("absolute"))
    relative_value = values.get("rel", values.get("relative"))
    absolute = _finite_decimal(absolute_value) if absolute_value is not None else Decimal(0)
    relative = _finite_decimal(relative_value) if relative_value is not None else Decimal(0)
    if absolute is None or relative is None or absolute < 0 or relative < 0:
        raise ValueError("tolerance must be non-negative")
    return Tolerance(absolute=absolute, relative=relative)


def _raw_entries(value: object) -> list[object]:
    if isinstance(value, list):
        return list(cast("list[object]", value))
    if isinstance(value, dict):
        result: list[object] = []
        for raw_key, item in cast("dict[object, object]", value).items():
            if not isinstance(raw_key, str) or not raw_key:
                raise ValueError("a script key must be text")
            mapped = _mapping(item)
            if mapped is None:
                raise ValueError("a script is not an object")
            if "id" in mapped and mapped["id"] != raw_key:
                raise ValueError("a script has two ids")
            result.append({"id": raw_key, **mapped})
        return result
    raise ValueError("scripts must be a list or object")


def _document_entries(document: object, bucket: str) -> list[Entry]:
    values = _mapping(document)
    raw_list: list[object] = []
    if values is None:
        if not isinstance(document, list):
            raise ValueError("figures file must be an object or a list")
        root_sources: dict[str, object] = {}
        default_tolerance: Tolerance | None = None
        unit_tolerances: dict[Unit, Tolerance] = {}
        raw_list = list(cast("list[object]", document))
    else:
        root_sources = {}
        for name in ("sources", "inputs", "keys"):
            if name in values:
                root_sources = _source_specs(values[name])
                break
        if "copy" in values:
            copy_spec = values["copy"]
            if not isinstance(copy_spec, (str, dict)):
                raise ValueError("copy must be a source key or object")
            if "copy" in root_sources and root_sources["copy"] != copy_spec:
                raise ValueError("copy is declared two ways")
            root_sources.setdefault("copy", cast("object", copy_spec))
        default_tolerance = None
        for name in ("tolerance", "approx", "compare"):
            if name in values:
                default_tolerance = _tolerance(values[name])
                break
        defaults = values.get("defaults")
        if defaults is not None:
            default_values = _mapping(defaults)
            if default_values is None:
                raise ValueError("defaults must be an object")
            for name in ("tolerance", "compare"):
                if name in default_values:
                    parsed_default = _tolerance(default_values[name])
                    if parsed_default is not None:
                        default_tolerance = parsed_default
                    break
        unit_tolerances = {}
        if "tolerances" in values:
            raw_tolerances = _mapping(values["tolerances"])
            if raw_tolerances is None:
                raise ValueError("tolerances must be an object")
            if {"abs", "absolute", "rel", "relative"} & set(raw_tolerances):
                parsed_tolerance = _tolerance(raw_tolerances)
                if parsed_tolerance is not None:
                    default_tolerance = parsed_tolerance
            else:
                for raw_unit, raw_tolerance in raw_tolerances.items():
                    if raw_unit not in UNITS:
                        raise ValueError("unknown tolerance unit")
                    parsed_unit = _tolerance(raw_tolerance)
                    if parsed_unit is not None:
                        unit_tolerances[raw_unit] = parsed_unit
        if "scripts" in values:
            raw_list = _raw_entries(values["scripts"])
        elif any(name in values for name in ("figures", "entries", "tiles")):
            for name in ("figures", "entries", "tiles"):
                if name in values:
                    raw_list = _raw_entries(values[name])
                    break
        elif "sql" in values:
            raw_list = [values]
        elif not values:
            raw_list = []
        else:
            raise ValueError("figures file has no scripts")

    entries: list[Entry] = []
    used_keys: set[str] = set(RESERVED_KEYS)
    used_tiles: set[tuple[str, str]] = set()
    for position, raw_item in enumerate(raw_list, start=1):
        raw = _mapping(raw_item)
        if raw is None:
            raise ValueError(f"figure {position} is not an object")
        script = raw.get("script")
        if isinstance(script, dict):
            raw = {**cast("dict[str, object]", script), **raw}
        elif isinstance(script, str) and "sql" not in raw:
            raw = {**raw, "sql": script}
        elif script is not None and not isinstance(script, dict):
            raise ValueError(f"figure {position} has a malformed script")
        page_value = raw.get("page")
        if isinstance(page_value, dict):
            page = _first_text(cast("dict[str, object]", page_value), "slug", "id", "name")
        else:
            page = _first_text(raw, "page", "slug", "page_slug", "page_id")
        label_value = raw.get("label")
        if isinstance(label_value, dict):
            label = _first_text(cast("dict[str, object]", label_value), "label", "text", "name")
        else:
            label = _first_text(raw, "label", "tile", "title") or _first_text(raw, "name")
        page, label = page.strip(), label.strip()
        if not page or not label:
            raise ValueError(f"figure {position} needs a page and label")
        target = (page, label)
        if target in used_tiles:
            raise ValueError("two figures name the same tile")
        used_tiles.add(target)
        raw_unit = raw.get("unit")
        if not isinstance(raw_unit, str) or raw_unit not in UNITS:
            raise ValueError(f"figure {position} has an unknown unit")
        unit = raw_unit
        if "sql" in raw:
            raw_sql = raw["sql"]
        else:
            raw_sql = _first_text(raw, "query", "select")
        if not isinstance(raw_sql, str) or not raw_sql.strip():
            raise ValueError(f"figure {position} needs sql")
        sql = raw_sql
        explicit_key = ""
        if "key" in raw or "id" in raw:
            explicit = raw["key"] if "key" in raw else raw["id"]
            if not isinstance(explicit, str) or not explicit.strip():
                raise ValueError(f"figure {position} has an empty key")
            explicit_key = explicit.strip()
        key = explicit_key or f"{page}: {label}"
        if key in used_keys:
            raise ValueError("a figure key repeats or is reserved")
        used_keys.add(key)
        tolerance = None
        for name in ("tolerance", "approx", "compare"):
            if name in raw:
                tolerance = _tolerance(raw[name])
                break
        if tolerance is None:
            tolerance = unit_tolerances.get(unit, default_tolerance)
        entries.append(Entry(
            key=key,
            page=page,
            label=label,
            unit=unit,
            sql=sql,
            sources=_entry_sources(raw, root_sources, bucket),
            tolerance=tolerance,
        ))
    return entries


def _read_text(location: str) -> str:
    parsed = urlparse(location)
    if parsed.scheme in ("http", "https"):
        response = request_with_retry(location, timeout=30, label="console page")
        if response.status_code != 200:
            raise OSError(f"HTTP {response.status_code}")
        return response.content.decode("utf-8")
    if parsed.scheme == "file":
        return Path(unquote(parsed.path)).read_text(encoding="utf-8")
    if parsed.scheme:
        raise ValueError("unsupported page URL scheme")
    return Path(location).read_text(encoding="utf-8")


def _page_url(pages: str, slug: str) -> str:
    parsed = urlparse(pages)
    if parsed.scheme in ("http", "https"):
        return f"{pages.rstrip('/')}/{slug.lstrip('/')}"
    if parsed.scheme == "file":
        path = Path(unquote(parsed.path))
        if path.is_file():
            return (path.parent / slug.lstrip("/")).as_uri()
        return f"{pages.rstrip('/')}/{slug.lstrip('/')}"
    path = Path(pages)
    if path.is_file():
        return str(path.parent / slug.lstrip("/"))
    return str(path / slug.lstrip("/"))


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


def _tile_bodies(text: str) -> list[str]:
    bodies: list[str] = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped.startswith("- "):
            continue
        body = stripped[2:].strip()
        body = re.sub(r"\s*\[[^\[\]]*\]\s*$", "", body)
        body = _strip_note(body).strip()
        bodies.append(body)
    return bodies


def _lookup_tile(bodies: Sequence[str], label: str) -> tuple[TileState, str]:
    found: list[str] = []
    for body in bodies:
        if ": " not in body:
            continue
        found_label, value = body.rsplit(": ", 1)
        if found_label.strip() == label:
            found.append(value.strip())
    if not found:
        return "missing", ""
    if len(found) != 1:
        return "ambiguous", ""
    return "found", found[0]


def _read_pages(pages: str) -> dict[str, list[str]]:
    index = _read_text(pages)
    slugs: list[str] = []
    seen: set[str] = set()
    for line in index.splitlines():
        slug = line.strip()
        if not slug:
            continue
        if slug in seen:
            raise ValueError("page index repeats a slug")
        seen.add(slug)
        slugs.append(slug)
    if not slugs:
        raise ValueError("page index has no slugs")
    tiles: dict[str, list[str]] = {}
    for slug in slugs:
        tiles[slug] = _tile_bodies(_read_text(_page_url(pages, slug)))
    return tiles


def _fetch_bytes(source: Source, s3: S3Client) -> tuple[bytes, datetime | None]:
    if source.local is not None:
        return source.local.read_bytes(), datetime.fromtimestamp(source.local.stat().st_mtime, tz=timezone.utc)
    response = s3.get_object(Bucket=source.bucket, Key=source.key)
    raw_body = response["Body"]
    if isinstance(raw_body, (bytes, bytearray)):
        data = bytes(raw_body)
    else:
        data = cast("_Readable", raw_body).read()
    return data, _parse_iso(response.get("LastModified"))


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
    if last_modified is not None:
        found.append(last_modified)
    return tuple(found)


def _load_json(source: Source, s3: S3Client) -> LoadedSource:
    try:
        data, modified = _fetch_bytes(source, s3)
        raw_document = json_document(data.decode("utf-8"))
        if isinstance(raw_document, dict):
            document: object = cast("dict[str, object]", raw_document)
        elif isinstance(raw_document, list):
            document = cast("list[object]", raw_document)
        else:
            raise ValueError("json source must be an object or a list")
        return LoadedSource(
            source=source,
            document=document,
            last_modified=modified,
            write_times=_write_times(document, modified),
        )
    except Exception as exc:  # noqa: BLE001 - an unreadable source is not_known, never a match
        return LoadedSource(source=source, error=type(exc).__name__)


def _load_copy(source: Source, s3: S3Client, folder: Path, position: int) -> LoadedSource:
    try:
        data, modified = _fetch_bytes(source, s3)
        path = folder / f"copy-{position}.sqlite"
        _ = path.write_bytes(data)
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as connection:
            rows = cast("list[tuple[object, ...]]", connection.execute(
                "SELECT copied_at FROM copy_info"
            ).fetchall())
        if len(rows) != 1 or len(rows[0]) != 1:
            raise ValueError("copy_info must have one copied_at row")
        copied_at = _parse_iso(rows[0][0])
        if copied_at is None:
            raise ValueError("copy_info.copied_at is not a time")
        return LoadedSource(
            source=source,
            last_modified=modified,
            path=path,
            copied_at=copied_at,
        )
    except Exception as exc:  # noqa: BLE001 - the copy cannot be read, so the whole verdict is unknown
        return LoadedSource(source=source, error=type(exc).__name__)


def _quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _create_json_source(connection: sqlite3.Connection, source: LoadedSource) -> None:
    document = source.document
    values = _mapping(document)
    rows: list[object] | None = None
    if values is not None:
        if isinstance(values.get("rows"), list):
            rows = list(cast("list[object]", values["rows"]))
    elif isinstance(document, list):
        rows = list(cast("list[object]", document))
    doc_table = _quote(f"{source.source.name}_doc")
    _ = connection.execute(f"CREATE TABLE {doc_table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.execute(
        f"INSERT INTO {doc_table} (j) VALUES (?)",  # noqa: S608 - quoted identifier
        (json.dumps(document),),
    )
    if rows is None:
        return
    table = _quote(source.source.name)
    _ = connection.execute(f"CREATE TABLE {table} (j TEXT)")  # noqa: S608 - quoted identifier
    _ = connection.executemany(
        f"INSERT INTO {table} (j) VALUES (?)",  # noqa: S608 - quoted identifier
        [(json.dumps(row),) for row in rows],
    )


def _read_only_authorizer(
    action: int, arg1: str | None, arg2: str | None, _db: str | None, _source: str | None
) -> int:
    # json_each/json_tree initialise their eponymous virtual table by updating sqlite_master.
    # query_only is already ON, so a user statement cannot use that exception to write.
    if action == sqlite3.SQLITE_UPDATE and arg1 == "sqlite_master":
        return sqlite3.SQLITE_OK
    allowed = {
        sqlite3.SQLITE_SELECT,
        sqlite3.SQLITE_READ,
        sqlite3.SQLITE_FUNCTION,
        sqlite3.SQLITE_RECURSIVE,
    }
    if action not in allowed:
        return sqlite3.SQLITE_DENY
    if action == sqlite3.SQLITE_FUNCTION and (arg2 or "").lower() == "load_extension":
        return sqlite3.SQLITE_DENY
    return sqlite3.SQLITE_OK


def _run_query(
    entry: Entry, json_sources: Sequence[LoadedSource], copies: Sequence[LoadedSource]
) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(":memory:", uri=True)) as connection:
        table_names: set[str] = set()
        for source in json_sources:
            if source.document is None:
                continue
            for name in (source.source.name, f"{source.source.name}_doc"):
                if name in table_names:
                    raise ValueError("source table names collide")
                table_names.add(name)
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
        return cast("list[tuple[object, ...]]", cursor.fetchall())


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
        if re.fullmatch(rf"[+-]?(?:{_NUMBER}|\.[0-9]+)", text) is None:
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
    mapping = {
        ">=": "at least", "≥": "at least", "<=": "at most", "≤": "at most",
        ">": "more than", "<": "less than", "over": "more than", "under": "less than",
    }
    return mapping.get(word, word), text[match.end():]


def _parse_shown(raw: str, unit: Unit) -> Parsed | None:
    text = raw.strip()
    if unit == "text":
        return Parsed(kind="text", text=text)
    qualifier, rest = _qualifier(text)
    rest = rest.strip()
    if unit == "fraction":
        match = re.fullmatch(
            rf"(?P<num>[+-]?{_NUMBER})\s*(?:/|of)\s*(?P<den>[+-]?{_NUMBER})", rest, re.IGNORECASE,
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
            rf"(?P<before>[+-])?\s*\$\s*(?P<after>[+-])?\s*(?P<num>{_NUMBER})", rest,
        )
        if match is None or (match.group("before") and match.group("after")):
            return None
        sign = match.group("before") or match.group("after") or ""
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
        if len(row) == 2:
            numerator, denominator = _decimal(row[0]), _decimal(row[1])
            if numerator is None or denominator is None or denominator == 0:
                return None
            return Parsed(kind="fraction", numerator=numerator, denominator=denominator)
        if len(row) == 1:
            if isinstance(value, str):
                return _parse_shown(value, "fraction")
            number = _decimal(value)
            if number is not None:
                return Parsed(kind="number", number=number)
        return None
    if len(row) != 1:
        return None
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
        return expected
    return Parsed(kind="number", number=number, qualifier=expected.qualifier)


def _close(left: Decimal, right: Decimal, tolerance: Tolerance | None) -> bool:
    if left == right:
        return True
    if tolerance is None:
        return False
    allowed = tolerance.absolute + tolerance.relative * abs(left)
    return abs(left - right) <= allowed


def _satisfies(value: Decimal, bound: Decimal, qualifier: str) -> bool:
    if qualifier == "at least":
        return value >= bound
    if qualifier == "at most":
        return value <= bound
    if qualifier == "more than":
        return value > bound
    if qualifier == "less than":
        return value < bound
    return False


def _same(expected: Parsed, shown: Parsed, unit: Unit, tolerance: Tolerance | None) -> bool:
    if unit == "text":
        return expected.kind == "text" and shown.kind == "text" and expected.text.strip() == shown.text.strip()
    if unit == "fraction":
        expected_ratio: Decimal | None = None
        shown_ratio: Decimal | None = None
        if expected.kind == "fraction" and expected.numerator is not None and expected.denominator:
            expected_ratio = expected.numerator / expected.denominator
        elif expected.kind == "number":
            expected_ratio = expected.number
        if shown.kind == "fraction" and shown.numerator is not None and shown.denominator:
            shown_ratio = shown.numerator / shown.denominator
        if expected_ratio is None or shown_ratio is None:
            return False
        if shown.qualifier:
            return _satisfies(expected_ratio, shown_ratio, shown.qualifier)
        if expected.qualifier:
            return _satisfies(shown_ratio, expected_ratio, expected.qualifier)
        if expected.kind == "fraction" and shown.kind == "fraction":
            return expected.numerator == shown.numerator and expected.denominator == shown.denominator
        return _close(expected_ratio, shown_ratio, tolerance)
    if expected.kind != "number" or shown.kind != "number":
        return False
    if expected.number is None or shown.number is None:
        return False
    if shown.qualifier:
        return _satisfies(expected.number, shown.number, shown.qualifier)
    if expected.qualifier:
        return _satisfies(shown.number, expected.number, expected.qualifier)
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
    return names or "no source"


def _is_not_known(raw: str) -> bool:
    stripped = raw.strip().lower()
    return stripped in ("", "-", "–", "—", "not known", "unknown")


def _previous_not_known(s3: S3Client, bucket: str, check_id: str, entries: Sequence[Entry]) -> set[str]:
    key = namespaced_key(key_for(check_id), rehearsal_token())
    record = read_json_strict(s3, bucket, key)
    if record is None:
        return set()
    values = dict(record)
    if values.get("check_id") != check_id:
        raise ValueError("previous record has another check_id")
    if values.get("status") not in ("ok", "attention", "error"):
        raise ValueError("previous record has no valid status")
    findings = values.get("findings")
    if not isinstance(findings, list):
        raise ValueError("previous record findings is not a list")
    entry_keys = {entry.key for entry in entries}
    found: set[str] = set()
    for item in cast("list[object]", findings):
        finding = _mapping(item)
        if finding is None:
            raise ValueError("previous finding is not an object")
        item_key = finding.get("key")
        detail = finding.get("detail")
        condition = finding.get("condition")
        if not isinstance(item_key, str) or not isinstance(detail, str):
            raise ValueError("previous finding has no key or detail")
        if condition is not None and not isinstance(condition, str):
            raise ValueError("previous finding condition is not text")
        if item_key in entry_keys and (detail.startswith("not_known ") or condition == "not_known"):
            found.add(item_key)
    rows = values.get("rows")
    if rows is not None:
        if not isinstance(rows, list):
            raise ValueError("previous record rows is not a list")
        for item in cast("list[object]", rows):
            row = _mapping(item)
            if row is None:
                raise ValueError("previous row is not an object")
            for item_key in entry_keys:
                marker = row.get(item_key)
                if isinstance(marker, (int, float)) and not isinstance(marker, bool) and marker == 1:
                    found.add(item_key)
    return found


def _unknown_measurements(entries: Sequence[Entry], detail: str, now: datetime) -> list[Measurement]:
    results = [
        Measurement(key=key, state="unknown", detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now)
        for key in MEASUREMENTS
    ]
    for entry in entries:
        results.append(Measurement(
            key=entry.key, state="unknown", detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now,
        ))
    return results


def _measure(options: Options, now: datetime) -> tuple[list[Measurement], str, str]:
    boto3 = importlib.import_module("boto3")
    s3 = cast("S3Client", cast("_Boto3", boto3).client("s3"))
    entries: list[Entry] = []
    fatal = ""
    try:
        document = json_document(options.figures.read_text(encoding="utf-8"))
        entries = _document_entries(document, options.bucket)
    except Exception as exc:  # noqa: BLE001 - unreadable figures cannot measure any figure
        fatal = f"figures could not be read: {failure_location(exc)}"
    tiles: dict[str, list[str]] = {}
    if not fatal:
        try:
            tiles = _read_pages(options.pages)
        except Exception as exc:  # noqa: BLE001 - page index or page text unreadable is unknown
            fatal = f"page index could not be read: {failure_location(exc)}"

    loaded: dict[Source, LoadedSource] = {}
    previous: set[str] = set()
    with tempfile.TemporaryDirectory() as folder:
        if not fatal:
            needed: set[Source] = {source for entry in entries for source in entry.sources}
            ordered = sorted(needed, key=lambda item: (item.kind, item.name, item.key, item.bucket, str(item.local)))
            for position, source in enumerate(ordered, start=1):
                if source.kind == "json":
                    loaded[source] = _load_json(source, s3)
                else:
                    loaded[source] = _load_copy(source, s3, Path(folder), position)
            for source in ordered:
                if source.kind != "copy":
                    continue
                item = loaded[source]
                if item.error:
                    fatal = f"copy {source.key} could not be read: {item.error}"
                    break
                if item.copied_at is None:
                    fatal = f"copy {source.key} has no copy_info.copied_at"
                    break
                if item.copied_at > now + CLOCK_SKEW:
                    fatal = f"copy {source.key} copied_at is in the future"
                    break
                if now - item.copied_at > MAX_COPY_AGE:
                    fatal = f"copy {source.key} is stale: copied_at {item.copied_at.isoformat()}"
                    break
            if not fatal:
                try:
                    previous = _previous_not_known(s3, options.bucket, options.check_id, entries)
                except Exception as exc:  # noqa: BLE001 - an unreadable previous record is not no history
                    fatal = f"previous record could not be read: {failure_location(exc)}"
        if fatal:
            return _unknown_measurements(entries, fatal, now), fatal, "unknown"

        outcomes: list[Outcome] = []
        checked = mismatches = moved = not_known = 0
        for entry in entries:
            checked += 1
            bodies = tiles.get(entry.page)
            if bodies is None:
                outcomes.append(Outcome(
                    entry, f"no_tile {entry.page}: no page or no tile {entry.label!r}", "attention",
                ))
                continue
            tile_state, shown_raw = _lookup_tile(bodies, entry.label)
            if tile_state == "missing":
                outcomes.append(Outcome(
                    entry, f"no_tile {entry.page}: no tile labelled {entry.label!r}", "attention",
                ))
                continue
            if tile_state == "ambiguous":
                outcomes.append(Outcome(
                    entry, f"no_tile {entry.page}: ambiguous duplicate tile label {entry.label!r}", "attention",
                ))
                continue
            entry_loaded = [loaded[source] for source in entry.sources]
            unreadable = [item for item in entry_loaded if item.source.kind == "json" and item.error]
            if unreadable:
                not_known += 1
                names = ", ".join(f"{item.source.name} ({item.source.key}): {item.error}" for item in unreadable)
                detail = f"not_known {entry.page} {entry.label}: source could not be read: {names}"
                persistent = entry.key in previous
                outcomes.append(Outcome(
                    entry, detail, "attention" if persistent else "unknown", 1.0 if persistent else None,
                ))
                continue
            copies = [
                item for item in entry_loaded
                if item.source.kind == "copy" and item.copied_at is not None
            ]
            json_sources = [item for item in entry_loaded if item.source.kind == "json"]
            if copies:
                copy_times = [item.copied_at for item in copies if item.copied_at is not None]
                copied_at = min(copy_times)
                if any(
                    moment > copied_at
                    for item in json_sources
                    for moment in item.write_times
                ):
                    moved += 1
                    outcomes.append(Outcome(
                        entry,
                        f"{entry.page} {entry.label}: moved; source changed after copy of {copied_at.isoformat()}",
                        "ok",
                    ))
                    continue
            try:
                rows = _run_query(entry, json_sources, copies)
            except Exception as exc:  # noqa: BLE001 - a refused or broken query is never a match
                not_known += 1
                detail = (
                    f"not_known {entry.page} {entry.label}: query refused or failed: "
                    f"{type(exc).__name__}; source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))
                continue
            if not rows:
                not_known += 1
                detail = (
                    f"not_known {entry.page} {entry.label}: sql returned no row; "
                    f"source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))
                continue
            if len(rows) != 1:
                not_known += 1
                detail = (
                    f"not_known {entry.page} {entry.label}: sql returned {len(rows)} rows; "
                    f"source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))
                continue
            row = rows[0]
            expected_value = row[0] if row else None
            expected = _parse_expected(expected_value, entry.unit, row)
            if expected is None:
                not_known += 1
                detail = (
                    f"not_known {entry.page} {entry.label}: expected value could not be read; "
                    f"source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))
                continue
            if _is_not_known(shown_raw):
                not_known += 1
                detail = f"not_known {entry.page} {entry.label}: page shows no value"
                persistent = entry.key in previous
                outcomes.append(Outcome(
                    entry, detail, "attention" if persistent else "ok", 1.0,
                ))
                continue
            expected = _rounded(expected, entry.unit)
            expected_text = _format_parsed(expected, entry.unit)
            shown = _parse_shown(shown_raw, entry.unit)
            if shown is None:
                mismatches += 1
                detail = (
                    f"mismatch {entry.page} {entry.label}: shown value could not be parsed; "
                    f"expected {expected_text}; source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))
                continue
            shown_text = _format_parsed(shown, entry.unit)
            if _same(expected, shown, entry.unit, entry.tolerance):
                outcomes.append(Outcome(
                    entry, f"{entry.page} {entry.label}: shown {shown_text} matches {expected_text}", "ok",
                ))
            else:
                mismatches += 1
                detail = (
                    f"mismatch {entry.page} {entry.label}: shown {shown_text}; expected {expected_text}; "
                    f"source {_source_names(entry)}"
                )
                outcomes.append(Outcome(entry, detail, "attention", 1.0))

        results: list[Measurement] = [
            Measurement(
                key="figures_checked", state="ok", detail=f"{checked} figures checked",
                observed_at=now, max_age=MAX_AGE, final_at=now, value=float(checked),
            ),
            Measurement(
                key="mismatches", state="ok", detail=f"{mismatches} mismatches",
                observed_at=now, max_age=MAX_AGE, final_at=now, value=float(mismatches),
            ),
            Measurement(
                key="moved", state="ok", detail=f"{moved} moved",
                observed_at=now, max_age=MAX_AGE, final_at=now, value=float(moved),
            ),
            Measurement(
                key="not_known", state="ok", detail=f"{not_known} not known",
                observed_at=now, max_age=MAX_AGE, final_at=now, value=float(not_known),
            ),
        ]
        for outcome in outcomes:
            results.append(Measurement(
                key=outcome.entry.key,
                state=outcome.state,
                detail=outcome.detail,
                observed_at=now,
                max_age=MAX_AGE,
                final_at=now,
                value=outcome.value,
            ))
        detail = (
            f"{checked} checked: {mismatches} mismatches, {moved} moved, {not_known} not known; "
            + "; ".join(f"{item.entry.key} {item.state}" for item in outcomes)
        )
        if any(item.state == "unknown" for item in outcomes):
            state = "unknown"
        elif any(item.state == "attention" for item in outcomes):
            state = "attention"
        else:
            state = "ok"
        return results, detail, state


def measure(options: Options, now: datetime) -> list[Measurement]:
    return _measure(options, now)[0]


def _figure_keys(path: Path, bucket: str) -> tuple[str, ...]:
    try:
        document = json_document(path.read_text(encoding="utf-8"))
        entries = _document_entries(document, bucket)
    except Exception:  # noqa: BLE001 - measure reports the unreadable file as unknown
        return MEASUREMENTS
    return (*MEASUREMENTS, *(entry.key for entry in entries))


def main(argv: Sequence[str] | None = None) -> int:
    parser = ArgumentParser(prog="python -m nousergon_lib.console_figures", description=__doc__,
                            allow_abbrev=False)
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
    logged = {"detail": "", "state": "unknown"}

    def measured() -> list[Measurement]:
        results, detail, state = _measure(options, now)
        logged["detail"] = detail
        logged["state"] = state
        return results

    code = run_check(
        check_id,
        measured,
        label="Console figures",
        expected=_figure_keys(figures, bucket),
        bucket=bucket,
        cadence_minutes=cast(int, args.cadence_minutes),
        grace_minutes=cast(int, args.grace_minutes),
        publish=publish,
    )
    step_log(check_id, "figures", uuid4().hex, state=logged["state"], detail=logged["detail"])
    return code


if __name__ == "__main__":
    raise SystemExit(main())
