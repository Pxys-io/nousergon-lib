"""Each test names the production failure it prevents."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest

from nousergon_lib import review_wait
from nousergon_lib.run_check import Measurement

NOW = datetime(2026, 12, 20, 12, tzinfo=timezone.utc)
REPO, HEAD, OLD, REVIEWER = "example/a", "a" * 40, "b" * 40, "judge[bot]"


def ago(hours: float) -> str:
    return (NOW - timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


class World:
    """What GitHub answers. A path nobody asked for before fails."""

    def __init__(self) -> None:
        self.pulls: list[dict[str, Any]] = []
        self.answers: dict[str, list[Any]] = {}

    def add(self, *, complexity: str = "mid", opened: float = 9, pushed: float = 9, votes: tuple[tuple[str, str, str], ...] = (),
            ready: float | None = None, **over: Any) -> None:
        number = len(self.pulls) + 1
        self.pulls.append({
            "number": number, "title": f"change {number}", "html_url": f"https://example.test/{number}", "draft": False, "body": None,
            "created_at": ago(opened), "labels": [{"name": f"complexity:{complexity}"}], "user": {"login": "helper[bot]"},
            "head": {"sha": HEAD, "ref": "topic", "repo": {"full_name": REPO}}, "base": {"repo": {"full_name": REPO}}, **over})
        self.answers[f"/repos/{REPO}/pulls/{number}/reviews"] = [
            {"user": {"login": who}, "state": state, "commit_id": commit} for who, state, commit in votes]
        self.answers[f"/repos/{REPO}/issues/{number}/events"] = [{"event": "ready_for_review", "created_at": ago(ready)}] if ready else []
        self.answers[f"/repos/{REPO}/activity"] = [
            {"after": HEAD, "timestamp": ago(pushed)}, {"after": OLD, "timestamp": ago(pushed + 5)}]

    def get(self, path: str) -> tuple[object, str]:
        path = path.partition("?")[0]
        if path == f"/repos/{REPO}/pulls":
            return self.pulls, ""
        return self.answers[path], ""


@pytest.fixture
def world() -> World:
    return World()


def run(world: World, monkeypatch: pytest.MonkeyPatch, asked_by: str | None = None) -> tuple[dict[str, Measurement], list[int]]:
    rows: list[dict[str, Any]] = []
    monkeypatch.setattr(review_wait, "store_rows", lambda _id, found, **_: rows.extend(found))
    found = review_wait.measure(world.get, [REPO], REVIEWER, ["updater[bot]"], asked_by, 3, "review-wait", "bucket", False, NOW)
    return {one.key: one for one in found}, [row["number"] for row in rows]


def test_a_stopped_reviewer_goes_unseen(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.add(pushed=4)
    world.add(votes=(("somebody", "APPROVED", HEAD), (REVIEWER, "APPROVED", OLD), (REVIEWER, "COMMENTED", HEAD)))
    world.add(complexity="low", body="Red-line: 3")
    world.add(votes=((REVIEWER, "DISMISSED", HEAD),))
    found, rows = run(world, monkeypatch)
    assert found["oldest_hours"].state == "attention"
    assert "a#2" in found["oldest_hours"].detail
    assert sorted(rows) == [1, 2, 3, 4]


def test_a_change_that_waits_for_no_review_raises_the_alarm(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.add(votes=((REVIEWER, "APPROVED", HEAD),))
    world.add(votes=((REVIEWER, "CHANGES_REQUESTED", HEAD),))
    world.add(complexity="low")
    world.add(draft=True)
    world.add(user={"login": "updater[bot]"})
    world.add(head={"sha": HEAD, "repo": {"full_name": "outsider/a"}})
    world.add(head={"sha": HEAD, "repo": None})
    found, rows = run(world, monkeypatch)
    assert (found["oldest_hours"].state, found["waiting"].value, rows) == ("ok", 0, [])


@pytest.mark.parametrize("since", [{"pushed": 1.0}, {"ready": 1.0}])
def test_an_old_pull_request_that_only_now_asks_for_a_review_raises_the_alarm(
        world: World, monkeypatch: pytest.MonkeyPatch, since: dict[str, float]) -> None:
    world.add(**since)
    found, rows = run(world, monkeypatch)
    assert (found["oldest_hours"].state, found["oldest_hours"].value, rows) == ("ok", 1.0, [1])


def test_an_unknown_wait_is_reported_as_a_number(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    world.add()
    world.answers[f"/repos/{REPO}/activity"] = [{"after": OLD, "timestamp": ago(30)}]
    with pytest.raises(LookupError, match="a#1"):
        run(world, monkeypatch)


def test_a_change_that_its_author_holds_back_raises_the_alarm(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    def labels(*names: str) -> list[dict[str, str]]:
        return [{"name": name} for name in names]

    world.add(pushed=9)
    world.add(pushed=9, labels=labels("complexity:low", "review"))
    world.add(pushed=9, labels=labels("review"))
    asked = [("labeled", "review", 30), ("unlabeled", "review", 2), ("labeled", "review", 1), ("labeled", "other", 0.5)]
    world.answers[f"/repos/{REPO}/issues/3/events"] = [
        {"event": event, "label": {"name": name}, "created_at": ago(hours)} for event, name, hours in asked]
    found, rows = run(world, monkeypatch, "review")
    assert (found["oldest_hours"].state, rows) == ("attention", [2, 3])
    assert found["oldest_hours"].detail == "1 waited more than 3 hours for a review: a#2"
