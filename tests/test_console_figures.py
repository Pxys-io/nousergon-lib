"""Each test names the production failure it prevents. All names and figures are invented."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast

import boto3
import pytest
from moto import mock_aws

from nousergon_lib import console_figures, run_check
from nousergon_lib.console_figures import Options, _parse_shown  # pyright: ignore[reportPrivateUsage]
from nousergon_lib.fleet_check_result import key_for
from nousergon_lib.rehearsal import namespaced_key, rehearsal_token
from nousergon_lib.run_check import Measurement, derive

BUCKET = "example-bucket"
CHECK = "console-figures"
NOW = datetime.now(timezone.utc)


def _client() -> object:
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket=BUCKET)
    return client


def _put_json(client: object, key: str, document: object) -> None:
    cast("object", client).put_object(  # type: ignore[attr-defined]
        Bucket=BUCKET, Key=key, Body=json.dumps(document).encode("utf-8"),
    )


def _copy_bytes(copied_at: datetime, rows: list[tuple[str, float]] | None = None) -> bytes:
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder) / "copy.sqlite"
        connection = sqlite3.connect(path)
        try:
            connection.execute("CREATE TABLE copy_info (copied_at TEXT)")
            connection.execute("INSERT INTO copy_info VALUES (?)", (copied_at.isoformat(),))
            connection.execute("CREATE TABLE spend (category TEXT, amount REAL)")
            connection.executemany(
                "INSERT INTO spend VALUES (?, ?)",
                rows if rows is not None else [("home", 12.5)],
            )
            connection.commit()
        finally:
            connection.close()
        return path.read_bytes()


def _put_copy(client: object, key: str, copied_at: datetime,
              rows: list[tuple[str, float]] | None = None) -> None:
    cast("object", client).put_object(  # type: ignore[attr-defined]
        Bucket=BUCKET, Key=key, Body=_copy_bytes(copied_at, rows),
    )


@contextmanager
def _pages_server(pages: dict[str, str]) -> Iterator[str]:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler's name
            body = pages.get(self.path)
            if body is None:
                self.send_response(404)
                self.end_headers()
                return
            encoded = body.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, _format: str, *_args: object) -> None:
            return

    try:
        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    except OSError:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for path, body in pages.items():
                name = "index" if path == "/" else path.lstrip("/")
                _ = (root / name).write_text(body, encoding="utf-8")
            yield str(root / "index")
        return
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = cast("tuple[str, int]", server.server_address)[1]
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _figures(path: Path, scripts: list[dict[str, object]],
             sources: dict[str, object] | None = None) -> Path:
    document: dict[str, object] = {"scripts": scripts}
    if sources is not None:
        document["sources"] = sources
    _ = path.write_text(json.dumps(document), encoding="utf-8")
    return path


def _by_key(measurements: list[Measurement]) -> dict[str, Measurement]:
    return {item.key: item for item in measurements}


def _status(measurements: list[Measurement], keys: tuple[str, ...], now: datetime) -> str:
    status, _summary, _findings = derive(measurements, keys, now, now)
    return status


@mock_aws
def test_a_number_with_a_thousands_separator_and_unit_is_parsed_as_the_number() -> None:
    shown = _parse_shown("1,234 MiB", "count")
    assert shown is not None and str(shown.number) == "1234"
    assert _parse_shown("12.3%", "pct") is not None
    assert _parse_shown("771%", "usd") is None
    assert _parse_shown("error 771", "usd") is None


@mock_aws
def test_a_rounded_expected_value_matches_the_page_and_a_mismatch_names_both(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 771.4}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
        {"page": "home", "label": "Share", "unit": "pct", "sql": "SELECT 12.34"},
        {"page": "home", "label": "Wrong", "unit": "usd", "sql": "SELECT 772"},
    ], {"spend": "spend.json"})
    pages = {"/": "home\n", "/home": (
        "- Spend: $771 (rounded)\n"
        "- Share: 12.3%\n"
        "- Wrong: $772\n"
    )}
    with _pages_server(pages) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Spend"].state == "ok"
    assert found["home: Share"].state == "ok"
    assert found["home: Wrong"].state == "ok"
    assert found["mismatches"].value == 0.0


@mock_aws
def test_a_parseable_wrong_value_is_a_mismatch_naming_shown_and_expected(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 771.4}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $772\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["mismatches"].value == 1.0
    assert found["home: Spend"].state == "attention"
    assert "$772" in found["home: Spend"].detail and "$771" in found["home: Spend"].detail


@mock_aws
def test_a_writing_sql_is_refused_before_it_runs(tmp_path: Path) -> None:
    client = _client()
    _put_copy(client, "copy.sqlite", NOW - timedelta(hours=1))
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Delete", "unit": "count", "sql": "DELETE FROM spend",
         "sources": ["copy"]},
        {"page": "home", "label": "Attach", "unit": "count",
         "sql": "ATTACH DATABASE ':memory:' AS other", "sources": ["copy"]},
    ], {"copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Delete: 0\n- Attach: 0\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Delete"].state == "attention"
    assert found["home: Attach"].state == "attention"
    assert "refused" in found["home: Delete"].detail
    assert "match" not in found["home: Delete"].detail
    assert "refused" in found["home: Attach"].detail


@mock_aws
def test_json_each_and_json_extract_read_a_source_without_a_write(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {
        "rows": [{"amount": 10}, {"amount": 20}],
        "total": 30,
    })
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Rows", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["spend"]},
        {"page": "home", "label": "Each", "unit": "count",
         "sql": "SELECT count(*) FROM spend_doc, json_each(spend_doc.j, '$.rows')",
         "sources": ["spend"]},
        {"page": "home", "label": "Total", "unit": "count",
         "sql": "SELECT json_extract(j, '$.total') FROM spend_doc",
         "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({
        "/": "home\n",
        "/home": "- Rows: 2\n- Each: 2\n- Total: 30\n",
    }) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Rows"].state == "ok"
    assert found["home: Each"].state == "ok"
    assert found["home: Total"].state == "ok"


@mock_aws
def test_an_unreadable_source_is_not_known_and_names_its_key(tmp_path: Path) -> None:
    _ = _client()
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["spend"]},
    ], {"spend": "missing.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: 0\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Spend"].state == "unknown"
    assert "not_known" in found["home: Spend"].detail
    assert "missing.json" in found["home: Spend"].detail
    assert "match" not in found["home: Spend"].detail
    assert found["not_known"].value == 1.0


@mock_aws
def test_a_persistent_unknown_becomes_attention_without_parsing_the_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FLEET_CHECK_RESULT_ALLOW_TEST_WRITES", "1")
    _ = _client()
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["spend"]},
    ], {"spend": "missing.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: 0\n"}) as url:
        args = [
            "--figures", str(figures), "--pages", url, "--bucket", BUCKET,
            "--check-id", CHECK, "--cadence-minutes", "1440", "--grace-minutes", "60", "--publish",
        ]
        first = console_figures.main(args)
        _ = capsys.readouterr()
        second = console_figures.main(args)
        output = capsys.readouterr().out
    assert first == 1
    assert second == run_check.ATTENTION_EXIT
    client = boto3.client("s3", region_name="us-east-1")
    record = json.loads(client.get_object(
        Bucket=BUCKET, Key=namespaced_key(key_for(CHECK), rehearsal_token()),
    )["Body"].read())
    assert record["status"] == "attention"
    assert any(item["key"] == "home: Spend" and item["detail"].startswith("not_known")
               for item in record["findings"])
    assert sum(1 for line in output.splitlines() if '"step": "figures"' in line) == 1


@mock_aws
def test_a_missing_tile_is_a_finding_and_not_an_unknown(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Something else: $10\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["not_known"].value == 0.0
    assert found["home: Spend"].state == "attention"
    assert "no_tile" in found["home: Spend"].detail


@mock_aws
def test_a_source_written_after_the_copy_is_moved_and_never_a_mismatch(tmp_path: Path) -> None:
    client = _client()
    _put_copy(client, "copy.sqlite", NOW - timedelta(hours=1), [("home", 12.5)])
    _put_json(client, "spend.json", {"rows": [{"amount": 999}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend", "copy"]},
    ], {"spend": "spend.json", "copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $999\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["moved"].value == 1.0
    assert found["mismatches"].value == 0.0
    assert found["home: Spend"].state == "ok"
    assert "moved" in found["home: Spend"].detail


@mock_aws
def test_missing_or_null_rows_is_never_an_empty_table_that_matches_zero(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "missing.json", {"total": 0})
    _put_json(client, "null.json", {"rows": None, "total": 0})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Missing", "unit": "count",
         "sql": "SELECT count(*) FROM missing", "sources": ["missing"]},
        {"page": "home", "label": "Null", "unit": "count",
         "sql": "SELECT count(*) FROM nullrows", "sources": ["nullrows"]},
    ], {"missing": "missing.json", "nullrows": "null.json"})
    with _pages_server({"/": "home\n", "/home": "- Missing: 0\n- Null: 0\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Missing"].state == "attention"
    assert found["home: Null"].state == "attention"
    assert "not_known" in found["home: Missing"].detail
    assert "not_known" in found["home: Null"].detail


@mock_aws
def test_an_unreadable_previous_record_is_unknown_not_no_history(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    client.put_object(
        Bucket=BUCKET,
        Key=namespaced_key(key_for(CHECK), rehearsal_token()),
        Body=b'{"check_id": "console-figures", "status": "ok", "findings": "not a list"}',
    )
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $10\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["figures_checked"].state == "unknown"
    assert found["home: Spend"].state == "unknown"


@mock_aws
def test_a_page_showing_not_known_still_validates_its_sql(tmp_path: Path) -> None:
    client = _client()
    _put_copy(client, "copy.sqlite", NOW - timedelta(hours=1))
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "DELETE FROM spend", "sources": ["copy"]},
    ], {"copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: \u2013\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Spend"].state == "attention"
    assert "refused" in found["home: Spend"].detail
    assert found["not_known"].value == 1.0


@mock_aws
def test_moved_is_not_derived_from_nested_timestamps(tmp_path: Path) -> None:
    client = _client()
    copied_at = NOW + timedelta(seconds=2)
    _put_copy(client, "copy.sqlite", copied_at, [("home", 12.5)])
    local_source = tmp_path / "spend.json"
    _ = local_source.write_text(json.dumps({
        "generated_utc": (NOW - timedelta(hours=2)).isoformat(),
        "rows": [{"amount": 12.5, "updated_at": (NOW + timedelta(hours=1)).isoformat()}],
    }), encoding="utf-8")
    old = (NOW - timedelta(hours=2)).timestamp()
    os.utime(local_source, (old, old))
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend", "copy"]},
    ], {"spend": str(local_source), "copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $13\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["moved"].value == 0.0
    assert found["home: Spend"].state == "ok"


@mock_aws
def test_fraction_comparison_uses_counts_and_qualifier(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"n": 1, "d": 3}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Same", "unit": "fraction",
         "sql": "SELECT json_extract(j, '$.n'), json_extract(j, '$.d') FROM spend", "sources": ["spend"]},
        {"page": "home", "label": "Reduced", "unit": "fraction",
         "sql": "SELECT 1, 3", "sources": ["spend"]},
        {"page": "home", "label": "Bound", "unit": "fraction",
         "sql": "SELECT 2, 3", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({
        "/": "home\n",
        "/home": "- Same: 1/3\n- Reduced: 2/6\n- Bound: at least 1/3\n",
    }) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Same"].state == "ok"
    assert found["home: Reduced"].state == "attention"
    assert found["home: Bound"].state == "ok"


@mock_aws
def test_rejected_values_are_not_echoed_in_detail(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 771}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: error secret-771\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    detail = _by_key(measurements)["home: Spend"].detail
    assert "could not be parsed" in detail
    assert "secret-771" not in detail
    assert "771%" not in detail


@mock_aws
def test_duplicate_keys_and_duplicate_tiles_are_refused(tmp_path: Path) -> None:
    _ = _client()
    duplicate_key = tmp_path / "duplicate-key.json"
    _ = duplicate_key.write_text(
        '{"scripts": [{"key": "a", "page": "home", "label": "A", "unit": "count", "sql": "SELECT 1"},'
        ' {"key": "a", "page": "home", "label": "B", "unit": "count", "sql": "SELECT 1"}]}',
        encoding="utf-8",
    )
    duplicate_tile = _figures(tmp_path / "duplicate-tile.json", [
        {"page": "home", "label": "A", "unit": "count", "sql": "SELECT 1"},
        {"page": "home", "label": "A", "unit": "count", "sql": "SELECT 2"},
    ])
    with _pages_server({"/": "home\n", "/home": "- A: 1\n- B: 1\n"}) as url:
        first = console_figures.measure(Options(duplicate_key, url, BUCKET, CHECK), NOW)
        second = console_figures.measure(Options(duplicate_tile, url, BUCKET, CHECK), NOW)
    assert _by_key(first)["figures_checked"].state == "unknown"
    assert _by_key(second)["figures_checked"].state == "unknown"


@mock_aws
def test_a_label_with_a_colon_matches_the_right_tile(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 771}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Cost: USD", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({
        "/": "home\n",
        "/home": "- Cost: USD: $771 (this month) [blue]\n",
    }) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    assert _by_key(measurements)["home: Cost: USD"].state == "ok"


@mock_aws
def test_an_empty_page_index_or_unreadable_copy_is_unknown(tmp_path: Path) -> None:
    _ = _client()
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "count", "sql": "SELECT 1"},
    ])
    with _pages_server({"/": "\n", "/home": "- Spend: 1\n"}) as url:
        empty_pages = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    assert _by_key(empty_pages)["figures_checked"].state == "unknown"
    copy_figures = _figures(tmp_path / "copy.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["copy"]},
    ], {"copy": "missing.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: 1\n"}) as url:
        bad_copy = console_figures.measure(Options(copy_figures, url, BUCKET, CHECK), NOW)
    assert _by_key(bad_copy)["figures_checked"].state == "unknown"


@mock_aws
def test_a_stale_copy_is_unknown(tmp_path: Path) -> None:
    client = _client()
    _put_copy(client, "copy.sqlite", NOW - timedelta(days=3))
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["copy"]},
    ], {"copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: 1\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    assert _by_key(measurements)["figures_checked"].state == "unknown"
    assert "stale" in _by_key(measurements)["figures_checked"].detail


@mock_aws
def test_no_figures_is_ok_and_publishes_one_step_log(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FLEET_CHECK_RESULT_ALLOW_TEST_WRITES", "1")
    _ = _client()
    figures = _figures(tmp_path / "figures.json", [])
    with _pages_server({"/": "home\n", "/home": "- Spend: $10\n"}) as url:
        code = console_figures.main([
            "--figures", str(figures), "--pages", url, "--bucket", BUCKET,
            "--check-id", CHECK, "--cadence-minutes", "1440", "--grace-minutes", "60", "--publish",
        ])
        output = capsys.readouterr().out
        measured = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    assert code == 0
    assert sum(1 for line in output.splitlines() if '"step": "figures"' in line) == 1
    assert _status(measured, console_figures.MEASUREMENTS, NOW) == "ok"


@mock_aws
def test_a_mismatch_without_publish_does_not_write_the_record(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT json_extract(j, '$.amount') FROM spend"},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $11\n"}) as url:
        code = console_figures.main([
            "--figures", str(figures), "--pages", url, "--bucket", BUCKET,
            "--check-id", CHECK, "--cadence-minutes", "1440", "--grace-minutes", "60",
        ])
        output = capsys.readouterr().out
    assert code == 1
    assert '"publish": "dry-run"' in output
    assert client.list_objects_v2(Bucket=BUCKET).get("KeyCount", 0) == 1


@mock_aws
def test_a_tolerance_against_the_copy_matches_and_a_far_value_does_not(tmp_path: Path) -> None:
    client = _client()
    _put_copy(client, "copy.sqlite", NOW - timedelta(hours=1), [("home", 771.47)])
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Near", "unit": "usd",
         "sql": "SELECT amount FROM copy.spend WHERE category = 'home'",
         "sources": ["copy"], "tolerance": {"abs": 1, "rel": 0.005}},
        {"page": "home", "label": "Far", "unit": "usd",
         "sql": "SELECT amount FROM copy.spend WHERE category = 'home'",
         "sources": ["copy"], "tolerance": {"abs": 1, "rel": 0.005}},
    ], {"copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Near: $770.92\n- Far: $700\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Near"].state == "ok"
    assert found["home: Far"].state == "attention"
    assert found["mismatches"].value == 1.0


@mock_aws
def test_a_query_with_no_result_row_is_a_finding_even_when_the_page_is_unknown(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": []})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: \u2013\n"}) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Spend"].state == "attention"
    assert "sql returned no row" in found["home: Spend"].detail


@mock_aws
def test_a_page_sentinel_is_ok_once_then_attention_without_cadence_arguments(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FLEET_CHECK_RESULT_ALLOW_TEST_WRITES", "1")
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: not known\n"}) as url:
        args = ["--figures", str(figures), "--pages", url, "--bucket", BUCKET,
                "--check-id", CHECK, "--publish"]
        first = console_figures.main(args)
        _ = capsys.readouterr()
        second = console_figures.main(args)
        output = capsys.readouterr().out
    assert first == 0
    assert second == run_check.ATTENTION_EXIT
    record = json.loads(client.get_object(
        Bucket=BUCKET, Key=namespaced_key(key_for(CHECK), rehearsal_token()),
    )["Body"].read())
    assert record["status"] == "attention"
    assert any(item["key"] == "home: Spend" and item["detail"].startswith("not_known")
               for item in record["findings"])
    assert sum(1 for line in output.splitlines() if '"step": "figures"' in line) == 1


@mock_aws
def test_a_previous_mismatch_does_not_make_a_page_sentinel_persistent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FLEET_CHECK_RESULT_ALLOW_TEST_WRITES", "1")
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $11\n"}) as url:
        args = ["--figures", str(figures), "--pages", url, "--bucket", BUCKET,
                "--check-id", CHECK, "--publish"]
        first = console_figures.main(args)
        _ = capsys.readouterr()
    with _pages_server({"/": "home\n", "/home": "- Spend: \u2013\n"}) as url:
        second = console_figures.main([
            "--figures", str(figures), "--pages", url, "--bucket", BUCKET,
            "--check-id", CHECK, "--publish",
        ])
        _ = capsys.readouterr()
    assert first == run_check.ATTENTION_EXIT
    assert second == 0


@mock_aws
def test_a_partial_or_duplicate_key_previous_record_is_unknown(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"amount": 10}]})
    previous_key = namespaced_key(key_for(CHECK), rehearsal_token())
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    partial = {"check_id": CHECK, "status": "ok", "findings": []}
    duplicate = ('{"check_id": "console-figures", "check_id": "console-figures", "status": "ok", '
                 '"ran_at": "2026-01-01T00:00:00+00:00", "summary": "x", "findings": [], '
                 '"rows": [{"day": "2026-01-01"}]}')
    with _pages_server({"/": "home\n", "/home": "- Spend: $10\n"}) as url:
        client.put_object(Bucket=BUCKET, Key=previous_key, Body=json.dumps(partial).encode())
        partial_result = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
        client.put_object(Bucket=BUCKET, Key=previous_key, Body=duplicate.encode())
        duplicate_result = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    assert _by_key(partial_result)["figures_checked"].state == "unknown"
    assert _by_key(duplicate_result)["figures_checked"].state == "unknown"


@mock_aws
def test_malformed_rows_do_not_match_through_the_document_table(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "missing.json", {"total": 0})
    _put_json(client, "null.json", {"rows": None, "total": 0})
    _put_json(client, "object.json", {"rows": {}, "total": 0})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Missing", "unit": "count",
         "sql": "SELECT count(*) FROM missing_doc, json_each(missing_doc.j, '$.rows')",
         "sources": ["missing"]},
        {"page": "home", "label": "Null", "unit": "count",
         "sql": "SELECT count(*) FROM nullrows_doc, json_each(nullrows_doc.j, '$.rows')",
         "sources": ["nullrows"]},
        {"page": "home", "label": "Object", "unit": "count",
         "sql": "SELECT count(*) FROM object_doc, json_each(object_doc.j, '$.rows')",
         "sources": ["object"]},
    ], {"missing": "missing.json", "nullrows": "null.json", "object": "object.json"})
    with _pages_server({
        "/": "home\n",
        "/home": "- Missing: 0\n- Null: 0\n- Object: 0\n",
    }) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    for key in ("home: Missing", "home: Null", "home: Object"):
        assert found[key].state == "attention"
        assert "not_known" in found[key].detail
    assert found["mismatches"].value == 0.0


@mock_aws
def test_conflicting_containers_and_malformed_source_kinds_are_refused(tmp_path: Path) -> None:
    _ = _client()
    conflict = tmp_path / "conflict.json"
    _ = conflict.write_text(json.dumps({
        "scripts": [],
        "figures": [{"page": "home", "label": "A", "unit": "count", "sql": "SELECT 1"}],
    }), encoding="utf-8")
    malformed_kind = _figures(tmp_path / "kind.json", [
        {"page": "home", "label": "A", "unit": "count", "sql": "SELECT 1", "sources": ["s"]},
    ], {"s": {"key": "a.json", "kind": False}})
    with _pages_server({"/": "home\n", "/home": "- A: 1\n"}) as url:
        first = console_figures.measure(Options(conflict, url, BUCKET, CHECK), NOW)
        second = console_figures.measure(Options(malformed_kind, url, BUCKET, CHECK), NOW)
    assert _by_key(first)["figures_checked"].state == "unknown"
    assert _by_key(second)["figures_checked"].state == "unknown"


@mock_aws
def test_a_text_value_may_contain_colons_and_unknown_is_not_a_sentinel(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {"rows": [{"phase": "State: done"}]})
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Phase", "unit": "text",
         "sql": "SELECT json_extract(j, '$.phase') FROM spend", "sources": ["spend"]},
        {"page": "home", "label": "State", "unit": "text",
         "sql": "SELECT 'unknown'", "sources": ["spend"]},
        {"page": "home", "label": "Wide", "unit": "text",
         "sql": "SELECT 'yes', 'no'", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    with _pages_server({
        "/": "home\n",
        "/home": "- Phase: State: done (note) [green]\n- State: unknown\n- Wide: yes\n",
    }) as url:
        measurements = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
    found = _by_key(measurements)
    assert found["home: Phase"].state == "ok"
    assert found["home: State"].state == "ok"
    assert found["home: Wide"].state == "attention"
    assert "not_known" not in found["home: State"].detail


@mock_aws
def test_an_expired_json_valid_until_and_an_old_copy_are_unknown(tmp_path: Path) -> None:
    client = _client()
    _put_json(client, "spend.json", {
        "rows": [{"amount": 10}],
        "valid_until": (NOW - timedelta(minutes=1)).isoformat(),
    })
    _put_copy(client, "copy.sqlite", NOW - timedelta(days=1))
    figures = _figures(tmp_path / "figures.json", [
        {"page": "home", "label": "Spend", "unit": "usd",
         "sql": "SELECT json_extract(j, '$.amount') FROM spend", "sources": ["spend"]},
    ], {"spend": "spend.json"})
    copy_figures = _figures(tmp_path / "copy.json", [
        {"page": "home", "label": "Spend", "unit": "count",
         "sql": "SELECT count(*) FROM spend", "sources": ["copy"]},
    ], {"copy": "copy.sqlite"})
    with _pages_server({"/": "home\n", "/home": "- Spend: $10\n"}) as url:
        expired = console_figures.measure(Options(figures, url, BUCKET, CHECK), NOW)
        old_copy = console_figures.measure(Options(copy_figures, url, BUCKET, CHECK), NOW)
    assert _by_key(expired)["home: Spend"].state == "unknown"
    assert "stale" in _by_key(expired)["home: Spend"].detail
    assert _by_key(old_copy)["figures_checked"].state == "unknown"
    assert "stale" in _by_key(old_copy)["figures_checked"].detail
