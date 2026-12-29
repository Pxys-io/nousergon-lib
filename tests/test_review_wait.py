"""Each test names the production failure it prevents."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from nousergon_lib import review_wait
from nousergon_lib.review_request import Request
from nousergon_lib.run_check import Measurement

NOW = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)


def run(monkeypatch: pytest.MonkeyPatch, asked: dict[int, float | None], verdict: str | None = None) -> tuple[dict[str, Measurement], list[int]]:
    """``asked``: how many hours ago each pull request asked; None asks for nothing. Number 9 never had the label."""
    rows: list[dict[str, Any]] = []
    pulls = [{"number": number, "title": "t", "html_url": "u", "labels": [{"name": "review" if number != 9 else "other"}]} for number in [*asked, 9]]

    def review_request(_get: object, repo: str, number: int, label: str, reviewer: str) -> Request | None:
        assert (repo, label, reviewer) == ("example/a", "review", "judge[bot]")
        hours = asked[number]
        since = NOW - timedelta(hours=hours or 0)
        return None if hours is None else Request("1" * 40, since, verdict, since)  # type: ignore[arg-type]

    monkeypatch.setattr(review_wait, "review_request", review_request)
    monkeypatch.setattr(review_wait, "store_rows", lambda _id, found, **_: rows.extend(found))
    found = review_wait.measure(lambda _: (pulls, ""), ["example/a"], "judge[bot]", "review", 3, "review-wait", "bucket", False, NOW)
    return {one.key: one for one in found}, [row["number"] for row in rows]


def test_a_stopped_reviewer_goes_unseen_or_a_young_request_raises_the_alarm(monkeypatch: pytest.MonkeyPatch) -> None:
    found, rows = run(monkeypatch, {1: 1, 2: 4, 3: None})
    assert (found["oldest_hours"].state, found["oldest_hours"].value, found["waiting"].value, rows) == ("attention", 4, 2, [2, 1])
    assert found["oldest_hours"].detail == "1 waited more than 3 hours for a review: a#2"
    assert run(monkeypatch, {1: 1})[0]["oldest_hours"].state == "ok"


def test_an_answered_change_raises_the_alarm(monkeypatch: pytest.MonkeyPatch) -> None:
    found, rows = run(monkeypatch, {1: 9}, "CHANGES_REQUESTED")
    assert (found["oldest_hours"].state, found["waiting"].value, rows) == ("ok", 0, [])
