"""Each test names the production failure it prevents."""

from __future__ import annotations

import fcntl
import re
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from nousergon_lib import issue_expiry
from nousergon_lib.run_check import Measurement
from tests.test_issue_ledger import SETTINGS as LEDGER
from tests.test_issue_ledger import SPRINTS, T0, World, iso, milestone

SETTINGS = issue_expiry.Settings(
    days=14, kept_labels=frozenset({"decision"}), kept_repositories=frozenset({"b"}),
    queues={"a": frozenset({"ready"})}, label="not-now", most=20)


def repositories(*extra: str, archived: tuple[str, ...] = ()) -> list[dict[str, Any]]:
    return [{"full_name": f"example/{name}", "name": name, "archived": name in archived}
            for name in ("a", "b", "plans", *extra)]


class Run:
    def __init__(self, world: World, monkeypatch: pytest.MonkeyPatch) -> None:
        self.world = world
        self.settings = SETTINGS
        self.ledger = LEDGER
        self.local: list[dict[str, Any]] = []

        def api(method: str, path: str, token: str) -> tuple[object, str]:
            if path.startswith("/repos/example/a/milestones?"):
                return self.local, ""
            return world.api(method, path, token)

        monkeypatch.setattr(issue_expiry.issue_ledger, "api_json", api)
        self.written: list[tuple[str, str]] = []
        self.rows: list[dict[str, Any]] = []
        monkeypatch.setenv("GITHUB_TOKEN", "read")
        monkeypatch.setattr(issue_expiry, "org_repos", lambda _org, _token: repositories())
        monkeypatch.setattr(issue_expiry, "store_rows", lambda _id, rows, **_: setattr(self, "rows", rows))

    def write(self, repo: str, method: str, path: str, body: Mapping[str, object]) -> object:
        self.written.append((method, path))
        if path == "/repos/example/a/milestones":
            assert method == "POST" and not self.local
            self.local.append({**body, "number": 42})
            return self.local[0]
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
            assert method == "PATCH" and body["milestone"] == 42
            item["milestone"] = self.local[0]
            self.world.event(item, "milestoned", milestone=self.local[0])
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
    assert {row["number"]: row["closes_on"] for row in run.rows} == {
        1: "2026-12-15", 2: "2026-12-15", 3: "2026-12-15", 12: None}
    assert run.written == []
    found = run(14)
    assert (found["expired"].value, found["open"].value, found["closed"].value, found["without_home"].value) == (3, 12, 3, 1)
    assert is_open(world) == [4, 5, 6, 7, 8, 9, 10, 11, 12, 20]
    _ = run(17)
    assert is_open(world) == [4, 5, 6, 7, 8, 9, 10, 11, 12, 20]
    _ = run(18)
    assert (is_open(world), is_open(world, "b")) == ([4, 5, 6, 7, 8, 10, 11, 12, 20], [1])


def test_a_track_or_its_repository_keeps_unfinished_work_forever(world: World, run: Run) -> None:
    run.settings = SETTINGS.model_copy(update={"days": 1})
    parent = world.add("plans", 1)
    parent["sub_issues_summary"]["total"] = 1
    under(world.add("a", 1), "plans", 1)
    under(world.add("a", 2), "plans", 99)
    sibling = world.add("a", 3)
    under(sibling, "plans", 99)
    world.label(sibling, "ready")
    _ = run(3)
    assert (is_open(world), is_open(world, "plans")) == ([3], [])
    assert world.items["plans", 99]["state"] == "open"


def test_a_missing_track_goes_unnoticed_when_parent_links_remain(world: World, run: Run) -> None:
    world.close(world.items["plans", 99])
    under(world.add("a", 1), "plans", 99)
    with pytest.raises(ValueError, match="no open issue is a track"):
        _ = run(20)
    assert run.written == []


def test_a_bot_gets_less_time_than_a_person(world: World, run: Run) -> None:
    robot = world.add("a", 1)
    robot["user"] = {"login": "robot[bot]", "type": "Bot"}
    robot["author_association"] = "NONE"
    _ = run(3)
    assert is_open(world) == [1]


def test_an_old_issue_that_was_brought_back_has_one_day(world: World, run: Run) -> None:
    item = world.add("a", 1)
    item["performed_via_github_app"] = {"slug": "agent"}
    world.now = T0 + timedelta(days=12)
    world.event(item, "reopened")
    _ = run(25.9, publish=False)
    assert is_open(world) == [1]
    _ = run(26)
    assert is_open(world) == []


def test_one_run_closes_everything_after_a_wrong_setting(world: World, run: Run) -> None:
    for number in (1, 2, 3):
        _ = world.add("a", number)
    run.settings = SETTINGS.model_copy(update={"most": 2})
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
    _ = run(24, publish=False)
    assert is_open(world) == [1]
    _ = run(24.5)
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


def test_the_queue_or_family_keeps_last_weeks_work_after_monday(world: World, run: Run) -> None:
    items = {n: world.add("a", n) for n in range(3, 12)}
    for item in items.values():
        item["milestone"] = {"title": "Week 1", "due_on": "2027-01-03T00:00:00Z"}
    world.label(items[3], "ready")
    world.say(items[3], "Dropped: old reason")
    world.event(items[3], "reopened")
    world.say(items[3], "Dropped: outsider", trust="NONE")
    world.say(items[4], "Update\nDropped: the vendor has no such data")
    _ = world.add("a", 20, pull=True, body="Closes #5")
    world.say(items[6], "Waiting for: the vendor until 2027-01-10")
    items[7]["milestone"] = {"title": "Week 2", "due_on": "2027-01-10T00:00:00Z"}
    under(items[3], "a", 7)
    items[8]["milestone"] = {"title": "Later", "due_on": None}
    items[9]["assignees"] = [{"login": "ann"}]
    world.label(items[10], "decision")
    world.say(items[11], "Waiting for: the vendor until 2027-01-02")
    world.say(items[11], "Dropped: no reply")
    assert run(34)["expired"].value == 1  # only the undated issue
    run.written.clear()
    found = run(35)
    assert is_open(world) == [5, 6, 7, 9, 10, 20]
    assert (found["unexplained"].state, found["unexplained"].value) == ("attention", 1)
    assert "#3" in found["unexplained"].detail
    assert [path for _, path in run.written if path.endswith("/comments")] == ["/repos/example/a/issues/3/comments"]
    assert world.events[items[3]["node_id"]][-3]["body"].startswith("Dropped: not finished in Week 1.")
    assert run(36)["unexplained"].value == 0


def test_a_queue_hides_old_ad_hoc_work_or_reports_a_recent_reopening(world: World, run: Run) -> None:
    run.settings = SETTINGS.model_copy(update={"unlimited_labels": frozenset({"ongoing"})})
    for n in range(9, 13):
        item = world.add("a", n)
        world.label(item, "ad-hoc")
        world.label(item, "ready")
    world.label(world.items["a", 10], "ongoing")
    world.say(world.items["a", 11], "Waiting for: the vendor until 2027-01-10")
    assert run(13)["too_old"].value == 0
    world.event(world.items["a", 12], "reopened")
    found = run(15)["too_old"]
    assert (found.value, found.state, is_open(world)) == (1, "attention", [9, 10, 11, 12])
    assert "#9" in found.detail and "15 days" in found.detail and "Dropped: <why>" in found.detail
    assert [(row["number"], row["closes_on"]) for row in run.rows] == [(9, None)]


@pytest.mark.parametrize("undated", [False, True])
def test_unscheduled_work_misses_the_running_sprint_or_gets_tomorrows(
        world: World, run: Run, undated: bool) -> None:
    run.ledger = SPRINTS
    for n, start in enumerate((-11, -4, 3), 1):
        _ = milestone(world, n, T0 + timedelta(days=start))

    run.settings = SETTINGS.model_copy(update={"days": 1})
    items = {n: world.add("a", n) for n in range(13, 17)}
    for n in (13, 14, 15, 16):
        world.label(items[n], "ad-hoc")
    world.close(items[15])
    world.now = T0 + timedelta(days=1)
    for n in (12, 17, 18, 19):
        items[n] = world.add("a", n)
    if undated:
        for item in items.values():
            item["milestone"] = {"title": "Later", "due_on": None}
    _ = world.add("a", 20, pull=True, body="Refs #13")
    world.label(items[16], "started")
    items[16]["milestone"] = world.milestones[0]
    world.label(items[17], "sprint")
    items[18]["author_association"] = "NONE"
    items[19]["assignees"] = [{"login": "ann"}]
    assert run(1.5, publish=False)["kinds"].value == 0
    assert run.written == []
    found = run(1.5)
    assert (found["kinds"].state, found["kinds"].value, found["closed"].value) == ("ok", 5, 0)
    current = world.milestones[1]
    assert run.local == [{"title": "Sprint 2", "number": 42, "description": current["description"], "due_on": current["due_on"]}]
    assert items[12]["labels"] == items[19]["labels"] == [{"name": "ad-hoc"}]
    for n in (13, 15, 16, 19):
        assert items[n]["milestone"] == run.local[0]
    for n in (12, 14):
        assert not (items[n]["milestone"] or {}).get("due_on")
    assert items[16]["state"] == "open"
    assert len(run.written) == 7
    run.written.clear()
    assert run(2)["kinds"].value == 0
    assert run.written == []


def test_old_ad_hoc_work_is_closed_or_missed_until_the_next_run(world: World, run: Run) -> None:
    world.label(world.add("a", 1), "ad-hoc")
    world.label(world.add("a", 2), "ready")
    found = run(15)
    assert (found["expired"].value, found["too_old"].value, found["kinds"].value) == (0, 2, 1)
    assert [(row["number"], row["closes_on"]) for row in run.rows] == [(1, None), (2, None)]


def test_corrections_exceed_the_limit_or_repeat_on_retry(world: World, run: Run) -> None:
    run.settings = SETTINGS.model_copy(update={"most": 1})
    for n in (1, 2):
        _ = world.add("a", n)
    assert [run(1)["kinds"].value for _ in range(3)] == [1, 1, 0]
    assert len(run.written) == 2


def test_retry_after_milestone_creation_makes_a_duplicate(world: World, run: Run) -> None:
    run.ledger = SPRINTS
    run.settings = SETTINGS.model_copy(update={"most": 1})
    _ = milestone(world)
    item = world.add("a", 1)
    world.label(item, "ad-hoc")
    world.label(item, "started")

    assert run(1)["kinds"].value == 0
    assert run(1)["kinds"].value == 1
    assert item["milestone"] == run.local[0]
    assert len(run.written) == 2


def test_retry_after_a_failed_close_loses_the_warning_or_repeats_the_comment(
        world: World, run: Run, monkeypatch: pytest.MonkeyPatch) -> None:
    item = world.add("a", 1)
    item["milestone"] = {"title": "Week 1", "due_on": "2027-01-03T00:00:00Z"}
    with monkeypatch.context() as patch:
        def fail(*_args: object, **_kwargs: object) -> None:
            raise TimeoutError

        patch.setattr(world, "close", fail)
        with pytest.raises(TimeoutError):
            _ = run(35)
    assert run(35)["unexplained"].value == 1
    assert sum(path.endswith("/comments") for _, path in run.written) == 1
    assert sum(path.endswith("/labels") for _, path in run.written) == 1


def test_two_publishers_can_act_on_the_same_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    config, ledger = tmp_path / "settings", tmp_path / "ledger"
    _ = config.write_text(SETTINGS.model_dump_json())
    _ = ledger.write_text(LEDGER.model_dump_json())

    def check(*_args: object, **_kwargs: object) -> int:
        with config.open("rb") as other, pytest.raises(BlockingIOError):
            fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return 0

    monkeypatch.setattr(issue_expiry, "run_check", check)
    assert issue_expiry.main(["--config", str(config), "--ledger", str(ledger), "--publish",
                              "--bucket", "b", "--cadence-minutes", "1", "--grace-minutes", "1"]) == 0
    with config.open("rb") as other:
        fcntl.flock(other, fcntl.LOCK_EX | fcntl.LOCK_NB)
