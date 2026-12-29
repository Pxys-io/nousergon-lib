"""Each test names the failure it prevents. All names and figures are invented."""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterator, Mapping
from contextlib import closing
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

import boto3
import psycopg2
import pytest
from moto import mock_aws
from psycopg2.extensions import connection as Connection

from nousergon_lib import work_days
from nousergon_lib.work_days import DayRow, RefusedError, Settings, Source

ZONE = work_days.ZoneInfo("America/Los_Angeles")
TODAY = date(2026, 12, 28)
NOW = datetime(2026, 12, 28, 20, tzinfo=timezone.utc)
BUCKET = "example-bucket"
SHIPRU = Source(name="shipru", kind="shipru_record", key="ops/checks/shipru-metrics/latest.json", caller="shipru")
ROUTER = Source(name="router", kind="router_export", key="ops/router/spend/")
PRAXIS = Source(name="praxis", kind="praxis_history", key="ops/checks/praxis-metrics/history.jsonl", caller="praxis",
                daily=False)


def settings(*sources: Source, **extra: object) -> Settings:
    return Settings.model_validate({
        "schema": "console", "sources": [s.model_dump() for s in (sources or (SHIPRU,))],
        "own_source_callers": ["shipru"],
        "api_prices": {"model-a": [{"from": "2026-01-01", "input": "2", "cached": "0.10", "output": "10"},
                                   {"from": "2027-01-10", "input": "4", "cached": "0.20", "output": "20"}]},
        "plans": {"plan-model": {"name": "the-plan", "prices": [{"from": "2026-01-01", "usd_per_month": "100"}]}},
        **extra,
    })


def row(day: str, **fields: object) -> dict[str, object]:
    return {"date": day, "model": "model-a", "role": "writer", **fields}


def rows(document: Mapping[str, object], source: Source = SHIPRU, today: date = TODAY) -> list[work_days.Row]:
    return work_days.priced(settings(), source, work_days.shipru_rows(document), today)


@pytest.fixture
def db(server: str) -> Iterator[Connection]:
    with closing(psycopg2.connect(server)) as conn:
        with conn, conn.cursor() as cursor:
            cursor.execute("DROP SCHEMA IF EXISTS console CASCADE")
        yield conn


def store(conn: Connection, given: Settings, loaded: Mapping[str, list[work_days.Row]],
          yesterday: date = date(2026, 12, 27), covered: Mapping[str, set[date]] | None = None) -> work_days.Stored:
    with conn, conn.cursor() as cursor:
        return work_days.store(cursor, given, loaded, yesterday, NOW, covered)


def table(conn: Connection, columns: str = "source, date, model, paid_usd, api_usd") -> list[tuple[object, ...]]:
    with conn, conn.cursor() as cursor:
        cursor.execute(f"SELECT {columns} FROM console.work_day ORDER BY source, date, caller, model")  # noqa: S608 - the test's own text
        return cursor.fetchall()


def test_a_cost_by_api_is_its_tokens_at_the_list_price() -> None:
    [found] = rows({"days": [row("2026-12-24", tokens_in=1_000_000, tokens_cached=400_000, tokens_out=100_000)]})
    assert found.api_usd == Decimal("2.24")  # 1.2 + 0.04 + 1.0


def test_a_model_without_a_price_costs_nothing_by_api() -> None:
    [found] = rows({"days": [row("2026-12-24", model="model-z", tokens_in=10, tokens_out=1)]})
    assert found.api_usd is None


def test_a_new_price_rewrites_old_days() -> None:
    old, new = rows({"days": [row("2027-01-09", tokens_in=1_000_000, tokens_out=0),
                              row("2027-01-10", tokens_in=1_000_000, tokens_out=0)]}, today=date(2027, 1, 11))
    assert (old.api_usd, new.api_usd) == (Decimal(2), Decimal(4))


def test_an_api_row_is_paid_what_it_cost() -> None:
    [found] = rows({"days": [row("2026-12-24", cost_microusd=1_500_000)]})
    assert (found.payment, found.paid_usd) == ("api", Decimal("1.5"))


@pytest.mark.parametrize("bad", [
    {"days": [row("2026-12-29")]},  # a date in the future
    {"days": [row("2026-12-24", attempts=-1)]},
    {"days": [row("2026-12-24"), row("2026-12-24")]},  # one key twice
    {"no_days": []},
])
def test_odd_input_is_refused(bad: Mapping[str, object]) -> None:
    with pytest.raises(RefusedError):
        rows(bad)


def test_an_unknown_field_is_ignored() -> None:
    assert rows({"days": [row("2026-12-24", something_new=3)]})


def test_router_rows_sum_successful_calls_and_leave_out_callers_with_their_own_source() -> None:
    records = [
        {"consumer": "neo", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z", "status": "success",
         "tokens_prompt": 1000, "tokens_cached": 0, "tokens_completion": 10, "spend_usd": 0.5},
        {"consumer": "neo", "model_served": "model-a", "started_at": "2026-12-25T19:00:00+00:00", "status": "success",
         "tokens_prompt": 2000, "tokens_cached": 1500, "tokens_completion": 20, "spend_usd": 0.25},
        {"consumer": "neo", "model_served": "model-a", "started_at": "2026-12-25T19:00:00Z", "status": "failure",
         "tokens_prompt": 9000, "tokens_cached": 0, "tokens_completion": 9, "spend_usd": 9},
        {"consumer": "shipru", "model_served": "model-a", "started_at": "2026-12-25T19:00:00Z", "status": "success",
         "tokens_prompt": 9000, "tokens_cached": 0, "tokens_completion": 9, "spend_usd": 9},
    ]
    [found] = work_days.router_rows({"spend_records": records}, ZONE, frozenset({"shipru"}))
    assert (found.caller, found.sessions, found.tokens_in, found.tokens_cached, found.cost_microusd) == (
        "neo", 2, 3000, 1500, 750_000)


def test_a_router_record_without_cached_tokens_is_unknown_not_zero() -> None:
    record = {"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z", "status": "success",
              "tokens_prompt": 10, "tokens_completion": 1, "spend_usd": 0.1}
    [found] = work_days.router_rows({"spend_records": [record]}, ZONE, frozenset())
    assert found.tokens_cached is None


def test_a_router_call_counts_on_its_local_day() -> None:
    record = {"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-26T03:00:00Z", "status": "success",
              "tokens_prompt": 10, "tokens_cached": 0, "tokens_completion": 1, "spend_usd": 0.1}
    [found] = work_days.router_rows({"spend_records": [record]}, ZONE, frozenset())
    assert found.date == date(2026, 12, 25)


def test_praxis_credits_a_merge_to_the_family_that_drafted_last() -> None:
    lines = [json.dumps({"repo": "o/r", "issue": 1, "history": [
        {"stage": "drafted", "at": "2026-12-10T18:00:00Z", "family": "deepseek"},
        {"stage": "failed", "at": "2026-12-10T19:00:00Z"},
        {"stage": "drafted", "at": "2026-12-11T18:00:00Z", "family": "openai"},
        {"stage": "landed", "at": "2026-12-11T20:00:00Z"}]}),
        json.dumps({"repo": "o/r", "issue": 2, "history": []})]
    found = {(r.model, r.date): (r.attempts, r.merged) for r in work_days.praxis_rows(lines, ZONE)}
    assert found == {("deepseek", date(2026, 12, 10)): (1, 0), ("openai", date(2026, 12, 11)): (1, 1)}
    assert {r.repository for r in work_days.praxis_rows(lines, ZONE)} == {"o/r"}


def test_a_plan_is_split_by_token_share_across_sources(db: Connection) -> None:
    given = settings(SHIPRU, ROUTER)
    shipru = rows({"days": [row("2026-12-24", model="plan-model", sessions=1, tokens_in=500, tokens_out=100)]})
    router = work_days.priced(given, ROUTER, [DayRow(date=date(2026, 12, 24), caller="neo", model="plan-model", sessions=1,
                                                     tokens_in=300, tokens_out=100)], TODAY)
    store(db, given, {"shipru": shipru, "router": router})
    paid = {source: value for source, _, _, value, _ in table(db)}
    day = Decimal(100) / 31
    assert paid["shipru"] == pytest.approx(day * Decimal("0.6"))
    assert paid["router"] == pytest.approx(day * Decimal("0.4"))


def test_a_plan_share_of_thirty_percent(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", sessions=1, tokens_in=300, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", sessions=1, tokens_in=700, tokens_out=0)]})
    store(db, settings(), {"shipru": loaded})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT paid_usd FROM console.work_day WHERE role = 'writer'")
        assert cursor.fetchone() == (pytest.approx(Decimal(100) / 31 * Decimal("0.3")),)


def test_running_twice_leaves_the_same_table(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-26", attempts=2, cost_microusd=10)]})
    store(db, settings(), {"shipru": loaded})
    first = table(db)
    store(db, settings(), {"shipru": loaded})
    assert table(db) == first


def test_a_date_the_record_no_longer_lists_is_kept_and_named(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-20", attempts=1)]})})
    days = [row(f"2026-12-{d}", attempts=1) for d in range(24, 28)]
    stored = store(db, settings(), {"shipru": rows({"days": days})})
    assert stored.kept["shipru"] == [date(2026, 12, 20)]
    assert date(2026, 12, 20) in {d for _, d, *_ in table(db)}
    assert stored.missing["shipru"] == [date(2026, 12, d) for d in range(20, 24)]


def test_a_key_the_record_no_longer_lists_goes(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24"), row("2026-12-24", model="model-b")]})})
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24")]})})
    assert [m for _, _, m, *_ in table(db)] == ["model-a"]


def test_an_empty_record_stores_nothing_and_names_each_date_missing(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-25")]})})
    stored = store(db, settings(), {"shipru": rows({"days": []})})
    assert len(table(db)) == 1
    assert stored.missing["shipru"] == [date(2026, 12, 25), date(2026, 12, 26), date(2026, 12, 27)]


def test_repaired_is_null_when_unknown_and_zero_when_zero(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24", sessions=1), row("2026-12-25", repaired_7d=0)]})})
    assert [r for (r,) in table(db, "repaired_7d")] == [None, 0]
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sum(repaired_7d), sum(sessions_without_api_usd) FROM console.work_period "
                       "WHERE date = '2026-12-24'")
        assert cursor.fetchone() == (None, 1)


def test_the_view_gives_week_and_month(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24", merged=1)]})})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT week, month, all_time FROM console.work_period")
        assert cursor.fetchone() == (date(2026, 12, 21), date(2026, 12, 1), "all")


def test_a_plan_share_with_unknown_tokens_is_unknown_not_the_whole_price(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", sessions=1, tokens_in=300, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", sessions=1)]})
    store(db, settings(), {"shipru": loaded})
    assert [paid for *_, paid, _ in table(db)] == [None, None]


def test_a_row_with_tokens_but_no_session_count_takes_its_share(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", tokens_in=600, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", sessions=1, tokens_in=400, tokens_out=0)]})
    store(db, settings(), {"shipru": loaded})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT role, paid_usd FROM console.work_day ORDER BY role")
        day = Decimal(100) / 31
        assert cursor.fetchall() == [("reviewer", pytest.approx(day * Decimal("0.4"))),
                                     ("writer", pytest.approx(day * Decimal("0.6")))]


def test_a_corrected_plan_price_reaches_rows_a_source_no_longer_lists(db: Connection) -> None:
    kept = rows({"days": [row("2026-12-24", model="plan-model", sessions=1, tokens_in=600, tokens_out=0)]})
    store(db, settings(), {"shipru": kept})
    cheaper = settings(SHIPRU, ROUTER, plans={"plan-model": {"name": "the-plan", "prices": [
        {"from": "2026-01-01", "usd_per_month": "62"}]}})
    router = work_days.priced(cheaper, ROUTER, [DayRow(date=date(2026, 12, 24), caller="neo", model="plan-model",
                                                       sessions=1, tokens_in=400, tokens_out=0)], TODAY)
    store(db, cheaper, {"router": router})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sum(paid_usd) FROM console.work_day")
        assert cursor.fetchone() == (pytest.approx(Decimal(2)),)


def test_two_sources_with_one_name_are_refused() -> None:
    with pytest.raises(ValueError, match="two sources have one name"):
        settings(SHIPRU, SHIPRU)


@pytest.mark.parametrize("field", ["tokens_prompt", "spend_usd"])
def test_a_negative_router_figure_is_refused(field: str) -> None:
    record = {"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z", "status": "success",
              "tokens_prompt": 10, "tokens_cached": 0, "tokens_completion": 1, "spend_usd": 0.1, field: -1}
    with pytest.raises(RefusedError):
        work_days.router_rows({"spend_records": [record]}, ZONE, frozenset())


def test_many_tiny_router_costs_are_summed_before_rounding() -> None:
    record = {"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z", "status": "success",
              "tokens_prompt": 1, "tokens_cached": 0, "tokens_completion": 1, "spend_usd": 0.0000004}
    [found] = work_days.router_rows({"spend_records": [record] * 1000}, ZONE, frozenset())
    assert found.cost_microusd == 400


def test_a_row_without_sessions_takes_no_share_of_a_plan(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", sessions=1, tokens_in=300, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", attempts=1)]})
    store(db, settings(), {"shipru": loaded})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT role, paid_usd FROM console.work_day ORDER BY role")
        assert cursor.fetchall() == [("reviewer", None), ("writer", pytest.approx(Decimal(100) / 31))]


def test_sessions_without_a_cost_are_counted_beside_a_partial_paid_sum(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24", sessions=3, unknown_cost_sessions=1,
                                                        cost_microusd=10)]})})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sessions_without_paid_usd FROM console.work_period")
        assert cursor.fetchone() == (1,)


@mock_aws
def test_a_dry_run_reads_every_source_and_writes_nothing(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)
    s3.put_object(Bucket=BUCKET, Key=SHIPRU.key, Body=json.dumps({"days": [row("2026-12-24", attempts=1)]}))
    export = {"spend_records": [{"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z",
                                 "status": "success", "tokens_prompt": 1, "tokens_cached": 0, "tokens_completion": 1,
                                 "spend_usd": 0.1}]}
    for day in ("26", "27"):
        s3.put_object(Bucket=BUCKET, Key=f"ops/router/spend/2026/12/{day}/router-spend-{day}.json.gz",
                      Body=gzip.compress(json.dumps(export if day == "27" else {"spend_records": []}).encode()))
    s3.put_object(Bucket=BUCKET, Key=PRAXIS.key, Body=b"")
    found = work_days.measure(settings(SHIPRU, ROUTER, PRAXIS), BUCKET, "work-days", False, NOW)
    assert [(m.key, m.state) for m in found] == [("load", "ok"), ("kept", "unknown"), ("missing_shipru", "unknown"),
                                                  ("missing_router", "unknown")]
    printed = json.loads(_json_block(capsys))
    assert {name: len(v) for name, v in printed.items()} == {"shipru": 1, "router": 1, "praxis": 0}


def _json_block(capsys: pytest.CaptureFixture[str]) -> str:
    out = capsys.readouterr().out
    return out[out.index("{\n"):out.rindex("\n}") + 2]


@mock_aws
def test_the_newest_export_written_is_read_and_other_files_are_not() -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)
    s3.put_object(Bucket=BUCKET, Key="ops/router/spend/2026/12/10/router-spend-a.json.gz", Body=b"older")
    s3.put_object(Bucket=BUCKET, Key="ops/router/spend/2026/12/9/router-spend-b.json.gz", Body=b"newer")
    s3.put_object(Bucket=BUCKET, Key="ops/router/spend/2026/12/9/router-spend-c.txt", Body=b"not an export")
    assert work_days.newest_export(s3, BUCKET, "ops/router/spend/").endswith("router-spend-b.json.gz")


def test_a_settings_file_that_cannot_be_read_says_so(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = tmp_path / "settings.yaml"
    config.write_text("a: 1\na: 2\n")
    with pytest.raises(SystemExit):
        work_days.main(["--bucket", BUCKET, "--cadence-minutes", "1440", "--grace-minutes", "60", "--config", str(config)])
    assert "cannot be read" in capsys.readouterr().err


def _call(**fields: object) -> dict[str, object]:
    return {"consumer": "gen", "model_served": "model-a", "started_at": "2026-12-25T18:00:00Z", "status": "success",
            "tokens_prompt": 1_000_000, "tokens_cached": 0, "tokens_completion": 0, "spend_usd": 0.1, **fields}


def test_a_router_row_without_any_known_cost_is_unknown_not_free() -> None:
    [found] = work_days.router_rows({"spend_records": [_call(spend_usd=None)]}, ZONE, frozenset())
    assert (found.cost_microusd, found.unknown_cost_sessions) == (None, 1)


def test_known_cached_tokens_are_priced_as_cached_when_another_call_lacks_them() -> None:
    calls = [_call(tokens_cached=1_000_000), _call(tokens_cached=None)]
    [found] = work_days.priced(settings(ROUTER), ROUTER,
                               work_days.router_rows({"spend_records": calls}, ZONE, frozenset()), TODAY)
    assert found.counts["tokens_cached"] is None
    assert found.api_usd == Decimal("2.1")  # 1M cached at 0.10 and 1M uncached at 2


def test_a_plan_row_with_no_sessions_and_no_tokens_leaves_the_others_their_share(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", sessions=1, tokens_in=300, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", sessions=0)]})
    store(db, settings(), {"shipru": loaded})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT role, paid_usd FROM console.work_day ORDER BY role")
        assert cursor.fetchall() == [("reviewer", None), ("writer", pytest.approx(Decimal(100) / 31))]


def test_a_plan_row_with_one_token_count_unknown_makes_the_day_unknown(db: Connection) -> None:
    loaded = rows({"days": [row("2026-12-24", model="plan-model", role="writer", sessions=1, tokens_in=300, tokens_out=0),
                            row("2026-12-24", model="plan-model", role="reviewer", tokens_in=300)]})
    store(db, settings(), {"shipru": loaded})
    assert [paid for *_, paid, _ in table(db)] == [None, None]


def test_a_kept_row_follows_a_model_moved_onto_a_plan(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24", model="model-b", sessions=1, tokens_in=600,
                                                        tokens_out=0, cost_microusd=5)]})})
    moved = settings(SHIPRU, ROUTER, plans={"plan-model": {"name": "the-plan", "prices": [
        {"from": "2026-01-01", "usd_per_month": "62"}]}, "model-b": {"name": "the-plan", "prices": [
        {"from": "2026-01-01", "usd_per_month": "62"}]}})
    router = work_days.priced(moved, ROUTER, [DayRow(date=date(2026, 12, 24), caller="neo", model="plan-model",
                                                     sessions=1, tokens_in=400, tokens_out=0)], TODAY)
    store(db, moved, {"router": router})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT model, payment, paid_usd FROM console.work_day ORDER BY model")
        assert cursor.fetchall() == [("model-b", "plan", pytest.approx(Decimal("1.2"))),
                                     ("plan-model", "plan", pytest.approx(Decimal("0.8")))]


def test_the_command_needs_only_its_settings_and_bucket(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    config = tmp_path / "settings.yaml"
    config.write_text("sources: []\n")
    with pytest.raises(SystemExit) as stopped:
        work_days.main(["--bucket", BUCKET, "--config", str(config)])
    assert stopped.value.code == 2
    assert "the settings are not valid" in capsys.readouterr().err  # not the command line


def test_a_narrower_price_added_later_leaves_past_days_their_price() -> None:
    given = settings(api_prices={"model-a": [{"from": "2026-01-01", "input": "2", "cached": "0", "output": "0"}],
                                 "model-a-mini": [{"from": "2027-01-01", "input": "1", "cached": "0", "output": "0"}]})
    [found] = work_days.priced(given, SHIPRU, work_days.shipru_rows(
        {"days": [row("2026-12-24", model="model-a-mini", tokens_in=1_000_000, tokens_out=0)]}), TODAY)
    assert found.api_usd == Decimal(2)


def test_every_missing_date_is_named_in_ranges() -> None:
    days = [date(2026, 12, d) for d in (1, 2, 3, 5, 9, 10)] + [date(2026, 11, 30)]
    assert work_days._dates(days) == "2026-11-30 to 2026-12-03, 2026-12-05, 2026-12-09 to 2026-12-10"


def test_a_plan_that_starts_later_changes_no_earlier_day() -> None:
    given = settings(plans={"model-a": {"name": "new-plan", "prices": [{"from": "2027-01-01", "usd_per_month": "10"}]}})
    [found] = work_days.priced(given, SHIPRU, work_days.shipru_rows({"days": [row("2026-12-24", cost_microusd=7)]}),
                               TODAY)
    assert (found.payment, found.paid_usd) == ("api", Decimal("0.000007"))


def test_a_router_date_emptied_by_a_left_out_caller_still_replaces_its_rows(db: Connection) -> None:
    given = settings(ROUTER, own_source_callers=[])
    first = work_days.priced(given, ROUTER, [DayRow(date=date(2026, 12, 24), caller="kit", model="model-a",
                                                    sessions=1)], TODAY)
    store(db, given, {"router": first})
    store(db, given, {"router": []}, covered={"router": {date(2026, 12, 24)}})
    assert table(db) == []


@mock_aws
def test_the_router_leaves_out_a_caller_that_another_sources_rows_name(capsys: pytest.CaptureFixture[str]) -> None:
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)
    s3.put_object(Bucket=BUCKET, Key=SHIPRU.key, Body=json.dumps({"days": [row("2026-12-24", caller="kit")]}))
    s3.put_object(Bucket=BUCKET, Key="ops/router/spend/router-spend-1.json.gz",
                  Body=gzip.compress(json.dumps({"spend_records": [_call(consumer="kit"), _call(consumer="neo")]}).encode()))
    work_days.measure(settings(SHIPRU, ROUTER, own_source_callers=[]), BUCKET, "work-days", False, NOW)
    printed = json.loads(_json_block(capsys))
    assert [r["caller"] for r in printed["router"]] == ["neo"]


def test_a_router_row_of_a_caller_kept_by_another_source_is_left_out_of_the_view(db: Connection) -> None:
    given = settings(SHIPRU, ROUTER, own_source_callers=[])
    store(db, given, {"shipru": rows({"days": [row("2026-12-24", caller="kit")]})})
    router = work_days.priced(given, ROUTER, [DayRow(date=date(2026, 12, 24), caller="kit", model="model-a",
                                                     sessions=1)], TODAY)
    store(db, given, {"shipru": rows({"days": []}), "router": router})
    assert sorted(s for s, *_ in table(db)) == ["router", "shipru"]  # kept, and counted once
    with db, db.cursor() as cursor:
        cursor.execute("SELECT source FROM console.work_period")
        assert cursor.fetchall() == [("shipru",)]


def test_a_date_the_router_covers_without_rows_still_starts_the_missing_range(db: Connection) -> None:
    given = settings(ROUTER)
    router = work_days.priced(given, ROUTER, [DayRow(date=date(2026, 12, 26), caller="neo", model="model-a")], TODAY)
    stored = store(db, given, {"router": router}, covered={"router": {date(2026, 12, 24), date(2026, 12, 26)}})
    assert stored.missing["router"] == [date(2026, 12, 25), date(2026, 12, 27)]


@pytest.mark.parametrize("line", ['{"repo": "o/r"}', '{"repo": "o/r", "history": ["drafted"]}'])
def test_a_damaged_history_line_is_refused(line: str) -> None:
    with pytest.raises(RefusedError):
        work_days.praxis_rows([line], ZONE)


def test_rows_without_a_session_count_add_no_unpriced_sessions(db: Connection) -> None:
    store(db, settings(PRAXIS), {"praxis": work_days.priced(settings(PRAXIS), PRAXIS, [
        DayRow(date=date(2026, 12, 24), model="deepseek", role="writer", attempts=3, merged=1)], TODAY)})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sessions_without_paid_usd, sessions_without_api_usd FROM console.work_period")
        assert cursor.fetchone() == (0, 0)


def test_router_rows_of_an_unknown_caller_or_an_unlisted_date_stay(db: Connection) -> None:
    given = settings(SHIPRU, ROUTER, own_source_callers=[])
    router = work_days.priced(given, ROUTER, [DayRow(date=date(2026, 12, d), caller=c, model="model-a", sessions=1)
                                              for d, c in ((23, "kit"), (24, None))], TODAY)
    store(db, given, {"router": router})
    store(db, given, {"shipru": rows({"days": [row("2026-12-23", caller="kit"), row("2026-12-24")]}),
                      "router": [r for r in router if r.key[1] == date(2026, 12, 24)]})
    assert sorted((s, d) for s, d, *_ in table(db)) == [
        ("router", date(2026, 12, 23)), ("router", date(2026, 12, 24)), ("shipru", date(2026, 12, 23)),
        ("shipru", date(2026, 12, 24))]


def test_calls_with_tokens_are_priced_when_one_call_lacks_them(db: Connection) -> None:
    calls = [_call(), _call(), _call(tokens_prompt=None)]
    [found] = work_days.priced(settings(ROUTER), ROUTER,
                               work_days.router_rows({"spend_records": calls}, ZONE, frozenset()), TODAY)
    assert (found.counts["tokens_in"], found.api_usd, found.api_unpriced_sessions) == (None, Decimal(4), 1)
    store(db, settings(ROUTER), {"router": [found]})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sessions_without_api_usd FROM console.work_period")
        assert cursor.fetchone() == (1,)


def test_a_second_router_source_does_not_delete_the_first(db: Connection) -> None:
    other = Source(name="router2", kind="router_export", key="ops/router2/")
    given = settings(ROUTER, other, own_source_callers=[])
    day = [DayRow(date=date(2026, 12, 24), caller="neo", model="model-a", sessions=1)]
    store(db, given, {"router": work_days.priced(given, ROUTER, day, TODAY),
                      "router2": work_days.priced(given, other, day, TODAY)})
    assert sorted(s for s, *_ in table(db)) == ["router", "router2"]


def test_a_date_once_covered_keeps_the_missing_range_open(db: Connection) -> None:
    given = settings(ROUTER)
    store(db, given, {"router": []}, covered={"router": {date(2026, 12, 20)}})
    stored = store(db, given, {"router": work_days.priced(given, ROUTER, [
        DayRow(date=date(2026, 12, 27), caller="neo", model="model-a")], TODAY)})
    assert stored.missing["router"][0] == date(2026, 12, 20)


def test_shipru_cannot_give_the_routers_pricing_fields() -> None:
    [found] = rows({"days": [row("2026-12-24", sessions=1, tokens_in=1_000_000, tokens_out=0, priced_sessions=0)]})
    assert (found.api_usd, found.api_unpriced_sessions) == (Decimal(2), 0)


def test_a_renamed_router_source_is_still_a_router(db: Connection) -> None:
    old = Source(name="old_router", kind="router_export", key="ops/old/")
    given = settings(old, ROUTER, own_source_callers=[])
    day = [DayRow(date=date(2026, 12, 24), caller="neo", model="model-a", sessions=1)]
    store(db, given, {"old_router": work_days.priced(given, old, day, TODAY)})
    store(db, settings(ROUTER), {"router": work_days.priced(given, ROUTER, day, TODAY)})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT source FROM console.work_period ORDER BY source")
        assert cursor.fetchall() == [("old_router",), ("router",)]


def test_a_known_unpriced_count_is_kept_when_sessions_are_unknown(db: Connection) -> None:
    store(db, settings(), {"shipru": rows({"days": [row("2026-12-24", unknown_cost_sessions=2)]})})
    with db, db.cursor() as cursor:
        cursor.execute("SELECT sessions_without_paid_usd FROM console.work_period")
        assert cursor.fetchone() == (2,)
