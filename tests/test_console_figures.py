"""Each console figure is compared with its source and every mismatch is reported."""

from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

from nousergon_lib import console_figures

BUCKET = "example-bucket"


def _write_copy(path: Path, copied_at: datetime) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE copy_info (copied_at text)")
        connection.execute("INSERT INTO copy_info VALUES (?)", (copied_at.isoformat(),))
        connection.execute("CREATE TABLE vals (abs real, rel real)")
        connection.execute("INSERT INTO vals VALUES (1, 0.005)")


@mock_aws
def _measure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    figures: object,
    pages: dict[str, str],
    sources: dict[str, object],
    copy_at: datetime | None = None,
) -> dict[str, tuple[str, str]]:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)
    for key, value in sources.items():
        body = json.dumps(value).encode() if not isinstance(value, bytes) else value
        s3.put_object(Bucket=BUCKET, Key=key, Body=body)
    if copy_at is not None:
        copy_path = tmp_path / "copy.sqlite"
        _write_copy(copy_path, copy_at)
        s3.put_object(Bucket=BUCKET, Key="copy.sqlite", Body=copy_path.read_bytes())
    pages_path = tmp_path / "pages"
    pages_path.mkdir(exist_ok=True)
    index = pages_path / "index"
    index.write_text("".join(f"{slug}\n" for slug in pages))
    for slug, text in pages.items():
        (pages_path / slug).write_text(text)
    figures_path = tmp_path / "figures.json"
    figures_path.write_text(json.dumps(figures))
    options = console_figures.Options(figures_path, str(index), BUCKET, "console-figures", False)
    return {item.key: (item.state, item.detail) for item in console_figures.measure(options, datetime.now(timezone.utc))}


def _single(shown: str, value: float = 771.47, *, unit: str = "usd", sql: str = "SELECT json_extract(j, '$.value') FROM spend",
            **extra: object) -> dict[str, object]:
    entry: dict[str, object] = {
        "page": "home", "label": "Spend", "unit": unit, "sql": sql,
    }
    entry.update(extra)
    return {
        "sources": {"spend": "spend.json"},
        "scripts": [entry],
        "pages": {"home": f"- Spend: {shown} (note) [blue]\n"},
    }


def _run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, figures: dict[str, object], *,
         sources: dict[str, object] | None = None, copy_at: datetime | None = None,
         pages: dict[str, str] | None = None) -> dict[str, tuple[str, str]]:
    chosen = pages if pages is not None else figures.pop("pages", {"home": "- Spend: $771\n"})
    return _measure(tmp_path, monkeypatch, figures, chosen,
                    sources or {"spend.json": {"rows": [{"value": 771.47}]}}, copy_at)


def test_a_whole_dollar_figure_matches_its_source_after_rounding(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    results = _run(tmp_path, monkeypatch, _single("$771"))
    assert results["mismatches"][0] == "ok"
    assert "match" in results["home: Spend"][1]


def test_a_different_whole_dollar_figure_is_a_mismatch_with_shown_expected_and_source(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    results = _run(tmp_path, monkeypatch, _single("$770"))
    assert results["mismatches"][0] == "ok"
    state, detail = results["home: Spend"]
    assert state == "attention" and "shown $770" in detail and "expected $771" in detail and "spend.json" in detail


@pytest.mark.parametrize(("shown", "finding"), [("$770.92", False), ("$700", True)])
def test_tolerance_accepts_a_small_difference_and_refuses_a_large_one(
        shown: str, finding: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single(shown, tolerance={"abs": 1, "rel": 0.005})
    results = _run(tmp_path, monkeypatch, figures)
    assert (results["home: Spend"][0] == "attention") is finding


def test_an_empty_figures_file_is_ok_with_zero_figures_checked(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    results = _run(tmp_path, monkeypatch, {"scripts": []})
    assert results["figures_checked"] == ("ok", "0 figures checked")


def test_an_empty_page_index_is_unknown(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    results = _run(tmp_path, monkeypatch, {"scripts": []}, pages={})
    assert results["figures_checked"][0] == "unknown"
    assert results["mismatches"][0] == "unknown"


def test_a_query_with_no_row_is_reported_as_a_finding_never_as_a_match(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single("$771", sql="SELECT 1 WHERE 0")
    results = _run(tmp_path, monkeypatch, figures)
    state, detail = results["home: Spend"]
    assert state == "attention" and "no row" in detail


def test_a_label_with_a_colon_is_everything_before_the_last_colon_space(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single("$771", label="Cost: USD", sql="SELECT 771")
    figures["pages"] = {"home": "- Cost: USD: $771 (note) [red]\n"}
    results = _run(tmp_path, monkeypatch, figures)
    assert results["home: Cost: USD"][0] == "ok"


def test_at_least_is_parsed_as_its_number_and_compared_for_at_least(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single("at least 40", sql="SELECT 45", unit="count")
    figures["pages"] = {"home": "- Spend: at least 40\n"}
    assert _run(tmp_path, monkeypatch, figures)["home: Spend"][0] == "ok"
    figures["pages"] = {"home": "- Spend: at least 40\n"}
    figures["scripts"][0]["sql"] = "SELECT 35"  # type: ignore[index]
    assert _run(tmp_path, monkeypatch, figures)["home: Spend"][0] == "attention"


def test_a_number_with_a_thousands_separator_and_unit_is_parsed_as_the_number(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single("1,234 MiB", sql="SELECT 1234", unit="count")
    figures["pages"] = {"home": "- Spend: 1,234 MiB\n"}
    assert _run(tmp_path, monkeypatch, figures)["home: Spend"][0] == "ok"


@pytest.mark.parametrize("sql", ["DELETE FROM spend", "ATTACH DATABASE ':memory:' AS other"])
def test_a_writing_sql_is_refused_before_it_runs(
        sql: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = _single("$771", sql=sql)
    results = _run(tmp_path, monkeypatch, figures)
    state, detail = results["home: Spend"]
    assert state == "attention" and "refused" in detail and "match" not in detail


def test_an_unreadable_source_is_not_known_and_names_its_key(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    figures = {
        "sources": {"missing": "ops/checks/missing/rows.json"},
        "scripts": [{"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT 1"}],
        "pages": {"home": "- Spend: $1\n"},
    }
    results = _run(tmp_path, monkeypatch, figures, sources={})
    state, detail = results["home: Spend"]
    assert state == "ok" and "not_known" in detail and "ops/checks/missing/rows.json" in detail


def test_a_source_written_after_the_copy_is_moved_and_never_a_mismatch(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime.now(timezone.utc)
    figures = {
        "sources": {"spend": "spend.json", "copy": "copy.sqlite"},
        "scripts": [{"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT 1"}],
        "pages": {"home": "- Spend: $999\n"},
    }
    sources = {"spend.json": {"generated_utc": datetime.fromtimestamp(now.timestamp() + 3600, timezone.utc).isoformat()}}
    results = _run(tmp_path, monkeypatch, figures, sources=sources, copy_at=now)
    assert results["home: Spend"][0] == "ok" and "moved" in results["home: Spend"][1]
    assert results["moved"] == ("ok", "1 moved")


def test_a_persistent_not_known_figure_becomes_a_finding_on_the_next_run(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("FLEET_CHECK_RESULT_ALLOW_TEST_WRITES", "1")
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        s3.put_object(Bucket=BUCKET, Key="spend.json", Body=b'{"rows": []}')
        pages = tmp_path / "pages"
        pages.mkdir()
        index = pages / "index"
        index.write_text("home\n")
        (pages / "home").write_text("- Spend: –\n")
        figures = tmp_path / "figures.json"
        figures.write_text(json.dumps({
            "sources": {"spend": "spend.json"},
            "scripts": [{"page": "home", "label": "Spend", "unit": "usd", "sql": "SELECT 1"}],
        }))
        argv = ["--figures", str(figures), "--pages", str(index), "--bucket", BUCKET,
                "--check-id", "console-figures", "--cadence-minutes", "1440", "--grace-minutes", "120"]
        assert console_figures.main(argv) == 1  # dry run
        first, _ = json.JSONDecoder().raw_decode(capsys.readouterr().out)
        assert first["status"] == "ok"
        assert console_figures.main([*argv, "--publish"]) == 0
        capsys.readouterr()
        assert console_figures.main(argv) == 1
        second, _ = json.JSONDecoder().raw_decode(capsys.readouterr().out)
        assert second["status"] == "attention"
        assert any(item["key"] == "home: Spend" for item in second["findings"])
