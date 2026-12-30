"""Each test names the production failure it prevents."""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from nousergon_lib import issue_expiry
from nousergon_lib.run_check import Measurement
from tests.test_issue_ledger import SETTINGS as LEDGER
from tests.test_issue_ledger import T0, World, iso

SETTINGS = issue_expiry.Settings(
    days=14, kept_labels=frozenset({"decision"}), kept_repositories=frozenset({"b"}),
    queues={"a": frozenset({"ready"})}, label="not-now", most=50)


def repositories(*extra: str, archived: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    return [{"full_name": f"example/{name}", "name": name, "archived": name in archived}
            for name in ("a", "b", "plans", *extra)]


class Run:
    def __init__(self, world: World, monkeypatch: pytest.MonkeyPatch) -> None:
        self.world = world
        self.settings = SETTINGS
        self.ledger = LEDGER
        self.plans: dict[str, list[dict[str, Any]]] = {}
        monkeypatch.setattr(issue_expiry.issue_ledger, "api_json", self.api)
        self.written: list[tuple[str, str]] = []
        self.rows: list[dict[str, Any]] = []
        monkeypatch.setenv("GITHUB_TOKEN", "read")
        monkeypatch.setattr(issue_expiry, "org_repos", lambda _org, _token: repositories())
        monkeypatch.setattr(issue_expiry, "store_rows", lambda _id, rows, **_: setattr(self, "rows", rows))

    def api(self, method: str, path: str, token: str) -> tuple[object, str]:
        if "/milestones?" in path:
            return self.plans.get(path.split("/")[3], []), ""
        if found := re.fullmatch(r"/repos/example/(\w+)/issues/(\d+)", path):
            return self.world.items[found[1], int(found[2])], ""
        return self.world.api(method, path, token)

    def write(self, repo: str, method: str, path: str, body: Mapping[str, object]) -> object:
        self.written.append((method, path))
        if path.endswith("/milestones"):
            assert method == "POST" and not self.plans.get(repo)
            made = {**body, "number": 42}
            self.plans[repo] = [made]
            return made
        found = re.search(r"/repos/example/(\w+)/issues/(\d+)", path)
        assert found
        item = self.world.items[found[1], int(found[2])]
        if path.endswith("/comments"):
            self.world.say(item, str(body["body"]), who="helper")
        elif path.endswith("/labels"):
            labels = body["labels"]
            assert isinstance(labels, list) and len(labels) == 1
            self.world.label(item, labels[0])
        elif "milestone" in body:
            assert method == "PATCH"
            item["milestone"] = next(plan for plan in self.plans[repo] if plan["number"] == body["milestone"])
            self.world.event(item, "milestoned", milestone=item["milestone"])
        else:
            assert body == {"state": "closed", "state_reason": "not_planned"}
            self.world.close(item, reason="not_planned")
        return None

    def __call__(self, days: float, *, publish: bool = True) -> dict[str, Measurement]:
        self.world.now = T0 + timedelta(days=days)
        return {one.key: one for one in issue_expiry.measure(
            self.settings, self.ledger, "issue-expiry", "bucket", publish, self.world.now, self.write)}


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    world = World()
    monkeypatch.setattr(issue_expiry.issue_ledger, "safe_urlopen", world.urlopen)
    world.label(world.add("plans", 99, body="## Goal\nIt works."), "track:other")
    return world


@pytest.fixture
def run(world: World, monkeypatch: pytest.MonkeyPatch) -> Run:
    return Run(world, monkeypatch)


def is_open(world: World, repo: str = "a") -> list[int]:
    return [number for (name, number), item in world.items.items() if name == repo and item["state"] == "open" and number != 99]


def under(item: dict[str, Any], repo: str, number: int) -> None:
    item["parent_issue_url"] = f"https://api.github.com/repos/example/{repo}/issues/{number}"


def test_an_issue_that_somebody_will_finish_is_closed(world: World, run: Run) -> None:
    track = world.add("plans", 1, body="## Goal\nIt works.")
    world.label(track, "track:console")
    items = {name: world.add("a", number) for number, name in enumerate(
        ("orphan", "item", "deeper", "assigned", "decision", "queued", "pulled", "waits", "due", "parent", "child", "outside"), 1)}
    track["sub_issues_summary"]["total"] = 1
    under(items["item"], "plans", 1)
    under(items["deeper"], "a", 2)
    items["assigned"]["assignees"] = [{"login": "ann"}]
    items["decision"]["labels"] = [{"name": "decision"}]
    items["queued"]["labels"] = [{"name": "ready"}]
    _ = world.add("a", 20, body="Closes #7", pull=True)
    world.say(items["waits"], "Waiting for: the vendor until 2026-12-15")
    items["due"]["milestone"] = {"title": "Next", "due_on": "2026-12-17T08:00:00Z"}
    under(items["child"], "a", 10)
    items["child"]["assignees"] = [{"login": "ann"}]
    items["outside"].update(author_association="NONE", performed_via_github_app={"slug": "agent"})
    _ = world.add("b", 1)
    assert run(13, publish=False)["expired"].value == 0
    assert {row["number"]: row["closes_on"] for row in run.rows} == {1: "2026-12-15", 2: "2026-12-15", 3: "2026-12-15", 12: None}
    assert run(14, publish=False)["expired"].value == 0
    assert run.written == []
    found = run(14)
    assert (found["expired"].value, found["open"].value, found["closed"].value, found["without_home"].value) == (3, 12, 3, 1)
    assert is_open(world) == [4, 5, 6, 7, 8, 9, 10, 11, 12, 20]
    # The dates have passed: the promise of a date holds only until then.
    _ = run(16)
    assert is_open(world) == [4, 5, 6, 7, 8, 9, 10, 11, 12, 20]
    _ = run(18)
    assert (is_open(world), is_open(world, "b")) == ([4, 5, 6, 7, 8, 10, 11, 12, 20], [1])


def test_a_parent_in_the_track_repository_keeps_its_family_forever(world: World, run: Run) -> None:
    track, item, below = world.add("plans", 1), world.add("a", 1), world.add("a", 2)
    track["sub_issues_summary"]["total"] = 1
    under(item, "plans", 1)
    under(below, "a", 1)
    _ = run(20)
    assert (is_open(world), is_open(world, "plans")) == ([], [])


def test_expiry_closes_issues_when_the_track_label_disappears(world: World, run: Run) -> None:
    world.items["plans", 99]["labels"] = []
    under(world.add("a", 1), "plans", 99)
    with pytest.raises(ValueError, match="no open issue is a track"):
        _ = run(20)
    assert is_open(world) == [1] and not run.written


def test_a_bot_gets_less_time_than_a_person(world: World, run: Run) -> None:
    robot = world.add("a", 11)
    robot["user"] = {"login": "robot[bot]", "type": "Bot"}
    robot["author_association"] = "NONE"
    assert run(3)["expired"].value == 0
    assert run.rows[0]["closes_on"] is None
    assert is_open(world) == [11]


def test_an_old_issue_that_was_brought_back_has_one_day(world: World, run: Run) -> None:
    item = world.add("a", 1)
    item["performed_via_github_app"] = {"slug": "agent"}
    world.now = T0 + timedelta(days=12)
    world.event(item, "reopened")
    _ = run(25.9, publish=False)
    assert run.rows[0]["closes_on"] == "2026-12-27"
    _ = run(26)
    assert is_open(world) == []


def test_one_run_closes_everything_after_a_wrong_setting(world: World, run: Run) -> None:
    run.settings = SETTINGS.model_copy(update={"most": 2})
    for number in (1, 2, 3):
        _ = world.add("a", number)
    found = run(15)["expired"]
    assert (found.state, found.value, is_open(world)) == ("attention", 2, [3])
    assert "more are due" in found.detail
    found = run(15.1)["expired"]
    assert (found.state, found.value, is_open(world)) == ("ok", 1, [])
    assert "more are due" not in found.detail


def test_an_issue_that_someone_just_took_is_closed(world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("a", 1)
    lists = issue_expiry.homes

    def take(*args: Any) -> Any:
        world.now += timedelta(minutes=1)
        item["updated_at"] = iso(world.now)
        return lists(*args)

    monkeypatch.setattr(issue_expiry, "homes", take)
    # The lists hold a copy from before the change.
    monkeypatch.setattr(issue_expiry.issue_ledger, "api_json", lambda *args: (
        [dict(one) for one in world.api(*args)[0]] if "timeline" not in args[1] else world.api(*args)[0], world.api(*args)[1]))
    assert (run(15)["expired"].value, is_open(world)) == (0, [1])


def test_an_issue_closes_hours_after_it_was_opened_because_midnight_passed(world: World, run: Run) -> None:
    world.now = T0 + timedelta(days=10, hours=11, minutes=30)
    world.add("a", 1)["performed_via_github_app"] = {"slug": "agent"}
    run.settings = SETTINGS.model_copy(update={"days": 1})
    _ = run(11, publish=False)
    assert run.rows[0]["closes_on"] == "2026-12-12"
    _ = run(11.5)
    assert is_open(world) == []


def test_the_parent_of_an_issue_that_waits_is_closed(world: World, run: Run) -> None:
    _, child = world.add("a", 1), world.add("a", 2)
    under(child, "a", 1)
    world.say(child, "Waiting for: the vendor until 2026-12-20")
    _ = run(15)
    assert is_open(world) == [1, 2]


def test_a_value_of_a_private_file_reaches_the_log(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (tmp_path / "wrong.yaml").write_text("days: private-value\n")
    with pytest.raises(SystemExit):
        _ = issue_expiry.main(["--config", str(tmp_path / "wrong.yaml"), "--ledger", str(tmp_path / "none.yaml"),
                               "--bucket", "b", "--cadence-minutes", "1", "--grace-minutes", "1"])
    said = capsys.readouterr().err
    assert ("days: int_parsing" in said, "private-value" in said) == (True, False)


def test_an_issue_named_by_an_open_pull_request_in_its_history_stays_open(world: World, run: Run) -> None:
    _ = world.add("a", 1)
    # The pull only mentions the issue, so the issue lists do not name it; its history does.
    _ = world.add("a", 2, body="Refs #1", pull=True)
    found = run(15)
    assert (is_open(world), found["expired"].value) == ([1, 2], 0)


def test_an_issue_closed_after_the_lists_were_read_is_not_touched(
        world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("a", 1)
    lists = issue_expiry.homes

    def close_after_read(*args: Any) -> Any:
        # Closed without changing updated_at, so only its state says it was touched.
        item["state"] = "closed"
        item["closed_at"] = iso(world.now)
        return lists(*args)

    monkeypatch.setattr(issue_expiry, "homes", close_after_read)
    found = run(15)
    assert (found["expired"].value, run.written, item["state"]) == (0, [], "closed")


def test_an_issue_in_an_archived_repository_is_not_read(
        world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("archived", 1)
    monkeypatch.setattr(issue_expiry, "org_repos",
                        lambda _org, _token: repositories("archived", archived=("archived",)))
    found = run(15)
    assert (item["state"], found["expired"].value) == ("open", 0)
    assert not any("/repos/example/archived/" in path for path in world.asked)


def test_an_issue_in_a_left_out_repository_is_not_read(
        world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("old", 1)
    monkeypatch.setattr(issue_expiry, "org_repos", lambda _org, _token: repositories("old"))
    found = run(15)
    assert (item["state"], found["expired"].value) == ("open", 0)
    assert not any("/repos/example/old/" in path for path in world.asked)


def test_an_ended_week_keeps_its_queue_or_family_home(world: World, run: Run) -> None:
    world.now = T0 + timedelta(days=34)  # Monday, 2027-01-04
    items = {number: world.add("a", number) for number in range(3, 9)}
    for item in items.values():
        item["milestone"] = {"title": "Week 1", "due_on": "2027-01-03T08:00:00Z"}
    world.label(items[3], "ready")
    under(items[3], "a", 7)
    world.say(items[3], "Dropped: before reopening")
    world.event(items[3], "reopened")
    world.say(items[3], "Dropped: outsider", trust="NONE")
    world.say(items[4], "Decision\nDropped: the vendor has no such data")
    _ = world.add("a", 20, body="Closes #5", pull=True)
    world.say(items[6], "Waiting for: review until 2027-01-01\nWaiting for: the vendor until 2027-01-10")
    items[7]["milestone"] = {"title": "Week 2", "due_on": "2027-01-10T08:00:00Z"}
    items[8]["milestone"] = {"title": "Later", "due_on": None}
    assert run(34)["expired"].value == 0
    assert run(35, publish=False)["unexplained"].value == 0
    assert not run.written
    found = run(35)
    assert (found["expired"].value, is_open(world)) == (2, [5, 6, 7, 8, 20])
    why = found["unexplained"]
    assert (why.state, why.value, why.detail) == ("attention", 1, "a#3")
    assert [path for _, path in run.written if path.endswith("/comments")] == ["/repos/example/a/issues/3/comments"]
    assert world.events[items[3]["node_id"]][-3]["body"].startswith("Dropped: not finished in Week 1.")
    world.say(items[6], "Waiting for: the vendor until 2027-01-02")
    world.say(items[6], "Dropped: no reply")
    assert run(35)["unexplained"].value == 0
    assert is_open(world) == [5, 7, 8, 20]


def test_old_ad_hoc_work_is_closed_or_hidden_by_a_queue(world: World, run: Run) -> None:
    run.settings = SETTINGS.model_copy(update={"unlimited_labels": frozenset({"later"})})
    for number in range(9, 14):
        item = world.add("a", number)
        world.label(item, "ad-hoc")
        if number != 13:
            world.label(item, "ready")
    world.label(world.items["a", 10], "later")
    world.say(world.items["a", 11], "Waiting for: the vendor until 2026-12-16")
    assert run(13)["too_old"].value == 0
    world.event(world.items["a", 12], "reopened")
    assert run(14)["too_old"].value == 0
    found = run(15)
    old = found["too_old"]
    assert (old.state, old.value, found["expired"].value) == ("attention", 2, 0)
    assert "#9" in old.detail and "15 days" in old.detail and "Dropped: <why>" in old.detail
    assert {row["number"]: row["closes_on"] for row in run.rows} == {9: None, 13: None}


def test_kind_corrections_touch_exempt_issues_or_repeat(world: World, run: Run) -> None:
    _ = world.add("a", 12)
    world.label(world.add("plans", 1), "sprint")
    _ = world.add("b", 1)
    world.add("a", 2)["author_association"] = "NONE"
    assert run(1)["kinds"].value == 1
    assert world.items["a", 12]["labels"] == [{"name": "ad-hoc"}]
    assert run(1)["kinds"].value == 0
    assert run.written == [("POST", "/repos/example/a/issues/12/labels")]


def test_started_and_recently_completed_work_goes_on_tomorrows_sprint(world: World, run: Run) -> None:
    run.ledger = LEDGER.model_copy(update={"cycle_prefix": "Sprint "})
    run.plans["plans"] = [
        {"number": n, "title": f"Sprint {n}", "description": f"starts: {iso(T0 + timedelta(days=day))}",
         "due_on": iso(T0 + timedelta(days=day + 6))} for n, day in enumerate((0, 7, 14), 1)]
    for number in range(13, 20):
        world.label(world.add("a", number), "ad-hoc")
    _ = world.add("a", 20, body="Refs #13", pull=True)
    world.items["a", 16]["milestone"] = run.plans["plans"][0]
    world.label(world.items["a", 16], "started")
    world.items["a", 17]["assignees"] = [{"login": "ann"}]
    world.close(world.items["a", 18])
    world.now = T0 + timedelta(days=11.5)
    world.close(world.items["a", 15])
    world.close(world.items["a", 19], reason="not_planned")
    unknown = world.add("a", 21)
    world.label(unknown, "ad-hoc")
    world.close(unknown, reason=None)
    assert run(13, publish=False)["kinds"].value == 0
    assert not run.written
    run.settings = SETTINGS.model_copy(update={"most": 2})
    found = run(13)
    assert (found["kinds"].value, found["expired"].state, found["closed"].value) == (2, "attention", 0)
    assert run(13)["kinds"].value == 2
    assert run.plans["a"] == [{**run.plans["plans"][1], "number": 42}]
    for number in (13, 15, 16, 17):
        assert world.items["a", number]["milestone"] == run.plans["a"][0]
    for number in (14, 18, 19, 21):
        assert world.items["a", number]["milestone"] is None
    run.written.clear()
    assert run(13)["kinds"].value == 0 and not run.written


def test_a_retry_repeats_the_drop_comment_after_a_failed_close(
        world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("a", 1)
    item["milestone"] = {"title": "Week 1", "due_on": "2026-12-06T08:00:00Z"}
    write = run.write

    def fail_close(repo: str, method: str, path: str, body: Mapping[str, object]) -> object:
        if method == "PATCH":
            raise TimeoutError
        return write(repo, method, path, body)

    with monkeypatch.context() as patch:
        patch.setattr(run, "write", fail_close)
        with pytest.raises(TimeoutError):
            _ = run(7)
    found = run(7)
    assert (found["expired"].value, found["unexplained"].value) == (1, 1)
    assert sum(path.endswith("/comments") for _, path in run.written) == 1


def test_a_missing_running_sprint_allows_partial_writes(world: World, run: Run) -> None:
    run.ledger = LEDGER.model_copy(update={"cycle_prefix": "Sprint "})
    _ = world.add("a", 1)
    item = world.add("a", 2)
    world.label(item, "ad-hoc")
    world.label(item, "started")
    with pytest.raises(ValueError, match="no sprint has started"):
        _ = run(15)
    assert not run.written


def test_an_undated_local_sprint_hides_an_issue_without_a_home(world: World, run: Run) -> None:
    run.ledger = LEDGER.model_copy(update={"cycle_prefix": "Sprint "})
    plan = {"number": 1, "title": "Sprint 1", "description": f"starts: {iso(T0)}", "due_on": iso(T0 + timedelta(days=6))}
    run.plans["plans"] = [plan]
    run.plans["a"] = [{**plan, "number": 7, "due_on": None}]
    item = world.add("a", 1)
    world.label(item, "ad-hoc")
    world.label(item, "started")
    assert run(1)["without_home"].value == 1
    assert item["milestone"]["number"] == 7
    assert run(1)["kinds"].value == 0
