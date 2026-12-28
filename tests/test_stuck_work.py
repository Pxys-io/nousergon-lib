"""Each test is named for the wrong list it prevents. All names are invented."""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Protocol, cast

import boto3
import pytest
import yaml
from krepis.rehearsal import REHEARSAL_PREFIX, RUN_TOKEN_ENV
from moto import mock_aws

from nousergon_lib import stuck_work

BUCKET = "example-bucket"
NOW = datetime.now(timezone.utc)


class S3(stuck_work.S3, Protocol):
    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> object: ...  # noqa: N803 - boto3's spelling


def config(**changed: object) -> stuck_work.Config:
    settings = cast("dict[str, object]", yaml.safe_load("""
        check_id: stuck-work
        bucket: example-bucket
        cadence_minutes: 60
        grace_minutes: 30
        sources:
          copy: {record: console-copy/console.sqlite, hours: 3}
          reviews: {record: review-wait/rows.json, hours: 3}
        finders:
          review:
            {hours: 1, reads: [reviews],
             sql: "SELECT row->>'url' AS item, row->>'title' AS what, row->>'since' AS since FROM REVIEWS"}
          failing:
            {hours: 2, reads: [copy],
             sql: "SELECT name AS item, state AS what, NULL AS since FROM copy.component WHERE state <> 'ok'"}
    """))
    return stuck_work.Config.model_validate({**settings, **changed})


@pytest.fixture
def s3() -> Iterator[S3]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=BUCKET)
        yield cast("S3", client)


def put(s3: S3, record: str, body: bytes) -> None:
    s3.put_object(Bucket=BUCKET, Key=f"ops/checks/{record}", Body=body)


def reviews(s3: S3, *waits: tuple[str, float]) -> None:
    put(s3, "review-wait/rows.json", json.dumps({"generated_utc": NOW.isoformat(), "rows": [
        {"url": url, "title": "a change", "since": (NOW - timedelta(hours=hours)).isoformat()} for url, hours in waits]}).encode())


def components(s3: S3, folder: Path, **states: str) -> None:
    file = folder / "made.sqlite"
    file.unlink(missing_ok=True)
    with closing(sqlite3.connect(file)) as db, db:
        _ = db.execute("CREATE TABLE copy_info (copied_at)")
        _ = db.execute("INSERT INTO copy_info VALUES (?)", (NOW.isoformat(),))
        _ = db.execute("CREATE TABLE component (name, state)")
        _ = db.executemany("INSERT INTO component VALUES (?, ?)", states.items())
    put(s3, "console-copy/console.sqlite", file.read_bytes())


def listed(s3: S3) -> list[dict[str, object]]:
    got = stuck_work.fetch(s3, BUCKET, "ops/checks/stuck-work/rows.json")
    assert got
    return cast("dict[str, list[dict[str, object]]]", json.loads(got))["rows"]


def run(s3: S3, later: float = 0, settings: stuck_work.Config | None = None) -> tuple[str, list[tuple[object, ...]]]:
    sources, _ = stuck_work.measure(settings or config(), s3, NOW + timedelta(hours=later), publish=True)
    return sources.state, [(row["kind"], row["item"], row["hours"]) for row in listed(s3)]


def test_an_item_is_listed_from_its_limit_on_and_the_longest_wait_comes_first(s3: S3, tmp_path: Path) -> None:
    reviews(s3, ("young", 0.5), ("old", 1.5), ("older", 9))
    components(s3, tmp_path, router="error")
    assert run(s3) == ("ok", [("review", "older", 9.0), ("review", "old", 1.5)])
    reviews(s3, ("young", 0.5), ("older", 9))
    assert run(s3, later=2) == ("ok", [("review", "older", 11.0), ("review", "young", 2.5), ("failing", "router", 2.0)])
    reviews(s3, ("late", -1.5))
    assert run(s3, later=2.7) == ("ok", [("failing", "router", 2.7), ("review", "late", 1.2)])


def test_an_item_without_a_date_counts_from_when_it_was_first_seen_and_anew_after_it_was_gone(
        s3: S3, tmp_path: Path) -> None:
    reviews(s3)
    components(s3, tmp_path, router="error")
    assert run(s3) == ("ok", [])
    assert run(s3, later=2) == ("ok", [("failing", "router", 2.0)])
    components(s3, tmp_path, router="ok")
    assert run(s3, later=2.1) == ("ok", [])
    components(s3, tmp_path, router="error")
    assert run(s3, later=2.2) == ("ok", [])


def test_an_item_that_loses_its_date_keeps_its_age(s3: S3, tmp_path: Path) -> None:
    components(s3, tmp_path, router="ok")
    reviews(s3, ("old", 5))
    assert run(s3) == ("ok", [("review", "old", 5.0)])
    put(s3, "review-wait/rows.json", json.dumps(
        {"generated_utc": NOW.isoformat(), "rows": [{"url": "old", "title": "a change"}]}).encode())
    assert run(s3, later=1) == ("ok", [("review", "old", 6.0)])


def test_a_source_that_is_missing_or_old_is_named_and_its_items_keep_their_age(s3: S3, tmp_path: Path) -> None:
    components(s3, tmp_path, router="error")
    assert run(s3) == ("attention", [("blind", "reviews", 0.0)])
    reviews(s3)
    state, rows = run(s3, later=4)
    assert state == "attention" and [(kind, item) for kind, item, _ in rows] == [
        ("blind", "reviews"), ("blind", "copy")]
    wide = config(sources={"copy": {"record": "console-copy/console.sqlite", "hours": 9},
                           "reviews": {"record": "review-wait/rows.json", "hours": 9}})
    assert run(s3, later=5, settings=wide) == ("ok", [("failing", "router", 5.0)])


@pytest.mark.parametrize("body", [b'{"rows": {}}', b'{"rows": ""}', b'{"rows": []}', b'{"rows": [], "ran_at": "2026-12-28"}', b"[]", b"{", b""])
def test_a_record_of_another_shape_is_named_and_not_read_as_an_empty_list(s3: S3, tmp_path: Path, body: bytes) -> None:
    components(s3, tmp_path, router="ok")
    put(s3, "review-wait/rows.json", body)
    assert run(s3) == ("attention", [("blind", "reviews", 0.0)])
    reviews(s3)
    for broken in (b"", b"no database at all" * 99, (tmp_path / "made.sqlite").read_bytes()[:-2048]):
        put(s3, "console-copy/console.sqlite", broken)
        assert run(s3) == ("attention", [("blind", "copy", 0.0)])


def test_a_query_without_the_three_columns_fails_the_run_and_leaves_the_last_list(s3: S3, tmp_path: Path) -> None:
    reviews(s3, ("old", 1.5))
    components(s3, tmp_path)
    _ = run(s3)
    url, rest = "row->>'url' AS item", "NULL AS since FROM reviews"
    for sql in (f"SELECT {url}, {rest}", f"SELECT 'x' AS item, {url}, 'x' AS what, {rest}", f"SELECT {url}, x'00' AS what, {rest}",
                f"SELECT NULL AS item, 'x' AS what, {rest}"):
        with pytest.raises(ValueError, match="must return"):
            _ = run(s3, settings=config(finders={"review": {"hours": 1, "reads": ["reviews"], "sql": sql}}))
    assert [row["item"] for row in listed(s3)] == ["old"]


@pytest.mark.parametrize("sql", [
    "SELECT name AS item, state AS what, NULL AS since FROM component",
    "SELECT 'x' AS item, count(*) AS what, NULL AS since FROM Copy.component",
])
def test_a_finder_can_not_read_a_source_it_does_not_name(s3: S3, tmp_path: Path, sql: str) -> None:
    reviews(s3, ("old", 1.5))
    components(s3, tmp_path, router="error")
    with pytest.raises(sqlite3.DatabaseError):
        _ = run(s3, settings=config(finders={"review": {"hours": 1, "reads": ["reviews"], "sql": sql}}))


def test_what_one_finder_writes_the_next_does_not_see(s3: S3, tmp_path: Path) -> None:
    reviews(s3, ("old", 1.5))
    components(s3, tmp_path)
    asked = {"hours": 1, "reads": ["reviews"], "sql": "SELECT row AS item, 'x' AS what, row->>'since' AS since FROM reviews"}
    emptied = {**asked, "sql": "DELETE FROM reviews RETURNING row AS item, row AS what, NULL AS since"}
    assert len(run(s3, settings=config(finders={"first": emptied, "second": asked}))[1]) == 1


@pytest.mark.parametrize(("name", "reads"), [("blind", "reviews"), ("review", "other")])
def test_a_finder_can_not_pass_for_a_missing_source_or_name_one_that_is_not_there(name: str, reads: str) -> None:
    with pytest.raises(ValueError, match="finder"):
        _ = config(finders={name: {"hours": 1, "reads": [reads], "sql": "SELECT 1"}})


@pytest.mark.parametrize("name", ["main", "temp", "sqlite_jobs"])
def test_a_source_can_not_take_a_name_that_sqlite_keeps(name: str) -> None:
    with pytest.raises(ValueError, match="keeps these names"):
        _ = config(sources={name: {"record": "x.json", "hours": 1}},
                   finders={"review": {"hours": 1, "reads": [name], "sql": "SELECT 1"}})


def test_a_copy_with_a_table_of_the_same_name_does_not_hide_a_list(s3: S3, tmp_path: Path) -> None:
    components(s3, tmp_path, router="error")
    put(s3, "review-wait/rows.json", json.dumps({"generated_utc": NOW.isoformat(), "rows": [{"url": "listed"}]}).encode())
    asked = {"hours": 1, "reads": ["copy", "component"],
             "sql": f"SELECT row->>'url' AS item, 'x' AS what, '{NOW - timedelta(hours=2)}' AS since FROM component"}  # noqa: S608
    sources = {"copy": {"record": "console-copy/console.sqlite", "hours": 3},
               "component": {"record": "review-wait/rows.json", "hours": 3}}
    _ = run(s3, settings=config(sources=sources, finders={"review": asked}))
    assert [row["item"] for row in listed(s3)] == ["listed"]


def test_a_record_from_the_future_is_not_believed_for_ever(s3: S3, tmp_path: Path) -> None:
    components(s3, tmp_path)
    put(s3, "review-wait/rows.json", json.dumps({"generated_utc": "2999-01-01T00:00:00Z", "rows": []}).encode())
    assert run(s3)[0] == "attention"


@pytest.mark.parametrize("since", ["2999-01-01T00:00:00+00:00", "", "soon"])
def test_a_wrong_date_is_no_quiet_way_off_the_list(s3: S3, since: str) -> None:
    reviews(s3, ("old", 1.5))
    sql = f"SELECT row->>'url' AS item, 'x' AS what, '{since}' AS since FROM reviews"  # noqa: S608
    with pytest.raises(ValueError, match="still to come|Invalid isoformat"):
        _ = run(s3, settings=config(finders={"review": {"hours": 1, "reads": ["reviews"], "sql": sql}}))


def test_a_field_with_an_accent_is_found(s3: S3) -> None:
    put(s3, "review-wait/rows.json", json.dumps({"generated_utc": NOW.isoformat(), "rows": [{"état": "ouvert"}]}).encode())
    sql = f"SELECT row->>'état' AS item, 'x' AS what, '{NOW - timedelta(hours=2)}' AS since FROM reviews WHERE row->>'état' <> ''"  # noqa: S608
    _ = run(s3, settings=config(finders={"review": {"hours": 1, "reads": ["reviews"], "sql": sql}}))
    assert ("review", "ouvert") in [(row["kind"], row["item"]) for row in listed(s3)]


def test_an_item_that_is_returned_twice_counts_once_with_its_longest_wait(s3: S3, tmp_path: Path) -> None:
    components(s3, tmp_path)
    reviews(s3, ("twice", 1.5), ("twice", 9), ("twice", 3))
    assert run(s3)[1] == [("review", "twice", 9.0)]


def test_two_lists_of_one_missing_record_are_two_rows(s3: S3) -> None:
    sources = {name: {"record": "x.json", "hours": 1, "list": name} for name in ("first", "second")}
    asked = {"hours": 1, "reads": ["first"], "sql": "SELECT 1"}
    assert {row[1] for row in run(s3, settings=config(sources=sources, finders={"review": asked}))[1]} == {"first", "second"}


def test_a_rehearsal_keeps_its_own_history(s3: S3, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    reviews(s3)
    components(s3, tmp_path, router="error")
    _ = run(s3)
    monkeypatch.setenv(RUN_TOKEN_ENV, f"{REHEARSAL_PREFIX}try")
    _ = stuck_work.measure(config(), s3, NOW + timedelta(hours=2), publish=True)
    sources, stuck = stuck_work.measure(config(), s3, NOW + timedelta(hours=2.5), publish=True)
    assert (sources.state, stuck.value) == ("ok", 0)
    assert listed(s3) == []
