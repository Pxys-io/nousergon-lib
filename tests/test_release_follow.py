"""release_follow: a pin moves only by a pull request, once, and an unreadable release is never `current`."""

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from nousergon_lib import agent_pr_lambda, release_follow
from nousergon_lib.release_follow import Follower, Function, Json, Settings, request_merge, request_open, run

OLD, NEW = b"old-lock", b"new-lock"
CONFIG = ("product/config.yaml",)
OPENER = Function(name="opener", region="here")
TEMPLATE = "https://github.com/example/product/releases/download/v{version}/{asset}"


class FakeGitHub:
    """``pull`` is the open proposal as GitHub states it alone; ``commits`` maps a commit to its first line."""

    def __init__(self, *, assets: tuple[str, ...] = ("host.lock",), pulls: tuple[Json, ...] = (),
                 pull: Json | None = None, commits: dict[str, str] | None = None, committer: str = "web-flow",
                 computing: int = 0, releases: tuple[Json, ...] | None = None) -> None:
        self.assets, self.pulls, self.pull, self.commits = assets, pulls, pull or {}, commits or {}
        self.releases = releases
        self.committer, self.computing = committer, computing
        self.reads: list[str] = []
        self.written: list[tuple[str, Json]] = []

    def get(self, path: str) -> object:
        self.reads.append(path)
        name = path.removeprefix("/repos/example/config/")
        if path.startswith("/repos/example/product/releases"):
            if self.releases is not None:
                return [] if "page=1" not in path else list(self.releases)
            return [] if "page=1" not in path else [
                {"tag_name": "v1.0.1", "draft": False, "prerelease": False, "published_at": "2026-12-23T00:00:00Z",
                 "assets": [{"name": name, "digest": f"sha256:{hashlib.sha256(NEW).hexdigest()}"}
                            for name in self.assets]},
                {"tag_name": "v1.0.0", "draft": False, "prerelease": False, "published_at": "2026-12-01T00:00:00Z",
                 "assets": [{"name": "host.lock"}]},
            ]
        if name.startswith("pulls?state=open&"):
            return [pull for pull in self.pulls if pull.get("state") == "open"]
        if name.startswith("pulls?state=all&"):
            return list(self.pulls)
        if name.startswith("pulls/"):
            self.computing -= 1
            return self.pull if self.computing < 0 else {**self.pull, "mergeable": None, "mergeable_state": "unknown"}
        if name.startswith("git/matching-refs/"):
            return [{"ref": "refs/heads/release-follow/example"}] if self.pulls else []
        if name.startswith("git/commits/"):
            return {"message": self.commits.get(name[-40:], "base"), "tree": {"sha": "t" * 40}}
        if name.startswith("commits/"):
            return {"author": {"login": "github-actions[bot]"}, "committer": {"login": self.committer},
                    "commit": {"verification": {"verified": True}}}
        raise AssertionError(path)

    def post(self, path: str, body: Json) -> object:
        self.written.append((path.removeprefix("/repos/example/config/"), body))
        return {"sha": "c" * 40}

    patch = post


def write_config(root: Path, config: str, *, product: str = "example", version: str = "1.0.0") -> None:
    path = root / config
    path.parent.mkdir()
    release = json.dumps({"version": version, "lock_sha256": hashlib.sha256(OLD).hexdigest(), "staged": False},
                         separators=(", ", ": "))
    _ = path.write_text(f"""deploy:
  product: {product}
  user: root
  group: root
  home: /
  root: /opt/{product}
  python: /usr/bin/python3
  release: {release}
  source: {{repository: example/config, config: {config}}}
  package: product
  lock_asset: host.lock
  release_url_template: "{TEMPLATE}"
  metric: {{namespace: Example, region: example-region}}
""")


def follower(tmp_path: Path, github: FakeGitHub, asked: list[object], *, merge: tuple[str, ...] = (),
             version: str = "1.0.0") -> Follower:
    write_config(tmp_path, CONFIG[0], version=version)
    settings = Settings(agent_pr_function=OPENER, follow=CONFIG,
                        merge=merge)
    return Follower(settings, tmp_path, "example/config", "b" * 40, github, fetch=lambda url: NEW,
                    open_pull=lambda branch, title, body: asked.append(title) or True,
                    merge_pull=lambda pull, head: asked.append((pull, head)) or True,
                    sleep=lambda seconds: None, now=datetime(2026, 12, 23, 6, tzinfo=timezone.utc))


THIS, OLDER = "chore(example): follow release 1.0.1", "chore(example): follow release 1.0.0.9"
HEAD = "h" * 40


def proposal(state: str, message: str, *, mergeable: bool | None = True, opened: str = "05:01",
             **more: Any) -> FakeGitHub:
    """GitHub with one open proposal whose commit offers what ``message`` says."""
    pull: Json = {"number": 5, "state": "open", "merged_at": None, "head": {"sha": HEAD}}
    return FakeGitHub(pulls=(pull,), commits={HEAD: message}, **{
        "pull": {**pull, "commits": 1, "created_at": f"2026-12-23T{opened}:00Z", "mergeable": mergeable, "mergeable_state": state}, **more})


def outcome(tmp_path: Path, github: FakeGitHub, capsys: pytest.CaptureFixture[str],
            merge: tuple[str, ...] = (), version: str = "1.0.0") -> tuple[Json, list[object]]:
    asked: list[object] = []
    status = run(follower(tmp_path, github, asked, merge=merge, version=version), "test")
    line = json.loads(capsys.readouterr().out)
    assert status == (line["outcome"] == "failed")
    return line, asked


def test_a_release_without_its_lock_is_a_failure_not_up_to_date(tmp_path: Path, capsys) -> None:
    github = FakeGitHub(assets=("other.lock",))
    line, asked = outcome(tmp_path, github, capsys)
    assert (line["outcome"], line["reason"]) == ("failed", "release_without_lock")
    assert not asked and not github.written


def test_a_newer_release_is_offered_once_and_the_checkout_is_never_edited(tmp_path: Path, capsys) -> None:
    github = FakeGitHub()
    line, asked = outcome(tmp_path, github, capsys)
    assert (line["outcome"], asked) == ("opened", [THIS])
    assert [path for path, _ in github.written] == ["git/trees", "git/commits", "git/refs"]
    assert '"version": "1.0.0"' in (tmp_path / "product" / "config.yaml").read_text()


@pytest.mark.parametrize(("state", "message", "mergeable"), [
    ("clean", OLDER, True),  # green: a newer release does not take away what a person is about to merge
    ("blocked", THIS, True),  # opened less than an hour ago: its checks may still run
    ("unknown", OLDER, None),  # GitHub never says
])
def test_a_standing_proposal_is_neither_doubled_nor_merged_without_the_setting(
        tmp_path: Path, capsys, state: str, message: str, mergeable: bool | None) -> None:
    github = proposal(state, message, mergeable=mergeable)
    line, asked = outcome(tmp_path, github, capsys)
    assert line["outcome"] == "pull_open" and not asked and not github.written


@pytest.mark.parametrize(("state", "message", "mergeable"), [
    ("blocked", OLDER, True), ("dirty", THIS, False),
    ("blocked", THIS, True),  # red, or its checks never started: nothing but a new pull request can start them
])
def test_a_proposal_that_is_not_green_after_an_hour_gives_way_to_a_new_pull_request_whose_checks_run(
        tmp_path: Path, capsys, state: str, message: str, mergeable: bool) -> None:
    github = proposal(state, message, mergeable=mergeable, opened="04:59")
    line, asked = outcome(tmp_path, github, capsys, merge=CONFIG)
    assert (line["outcome"], asked) == ("replaced", [THIS])
    assert github.written[-2:] == [("pulls/5", {"state": "closed", "title": f"replaced by: {THIS}"}),
                                   ("git/refs/heads/release-follow/example", {"sha": "c" * 40, "force": True})]


def test_a_green_proposal_is_merged_at_its_exact_commit_only_where_the_settings_say_so(tmp_path: Path, capsys) -> None:
    github = proposal("clean", OLDER, computing=2)  # the base moved, so GitHub first answers that it does not know
    line, asked = outcome(tmp_path, github, capsys, merge=CONFIG)
    assert (line["outcome"], asked) == ("merged", [(5, HEAD)])
    assert github.written == [("issues/5/labels", {"labels": ["complexity:low"]})]
    with pytest.raises(ValueError, match="follow does not"):
        _ = Settings(agent_pr_function=OPENER, follow=("one.yaml",), merge=("two.yaml",))


@pytest.mark.parametrize("change", ["second commit", "amended"])
@pytest.mark.parametrize("state", ["clean", "blocked"])
def test_what_somebody_else_put_on_the_branch_is_neither_merged_nor_replaced(
        tmp_path: Path, capsys, state: str, change: str) -> None:
    github = proposal(state, THIS, opened="01:00", committer="someone" if change == "amended" else "web-flow")
    if change == "second commit":
        github.pull["commits"] = 2
    line, asked = outcome(tmp_path, github, capsys, merge=CONFIG)
    assert line["outcome"] == "pull_open" and not asked and not github.written


@dataclass
class Clock:
    seconds: float = 0

    def read(self) -> float:
        return self.seconds

    def sleep(self, seconds: float) -> None:
        assert seconds > 0
        self.seconds += seconds


def waiting(job: Follower, minutes: int) -> Clock:
    clock = Clock()
    job.wait_minutes = minutes
    job.monotonic, job.sleep = clock.read, clock.sleep
    return clock


def lines(capsys: pytest.CaptureFixture[str]) -> list[Json]:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_a_proposal_opened_by_this_run_is_merged_when_its_checks_end(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    github = FakeGitHub()
    asked: list[object] = []
    job = follower(tmp_path, github, asked, merge=CONFIG)
    clock = waiting(job, 3)
    opened = proposal("blocked", THIS)

    def open_pull(branch: str, title: str, body: str) -> bool:
        assert (branch, title) == ("release-follow/example", THIS)
        _, commit = github.written[-1]
        assert isinstance(commit["sha"], str)
        head = {"sha": commit["sha"]}
        github.pulls = ({**opened.pulls[0], "head": head},)
        github.pull = {**opened.pull, "head": head}
        return True

    def sleep(seconds: float) -> None:
        clock.sleep(seconds)
        if clock.read() == 120:
            github.pull["mergeable_state"] = "clean"

    job.open_pull, job.sleep = open_pull, sleep
    assert run(job, "test") == 0
    assert [line["outcome"] for line in lines(capsys)] == ["opened", "pull_open", "merged"]
    assert asked == [(5, "c" * 40)]
    assert clock.read() == 120


def test_one_that_stays_red_fails_the_run_at_the_deadline_and_the_others_are_merged(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    red, green = proposal("blocked", THIS), proposal("blocked", THIS)
    green.pulls[0]["number"] = green.pull["number"] = 6
    green.pull["head"] = {"sha": "g" * 40}
    asked: list[object] = []
    job = follower(tmp_path, red, asked, merge=CONFIG)
    other = "other/config.yaml"
    write_config(tmp_path, other, product="other")
    configs = (*CONFIG, other)
    job.settings = Settings(agent_pr_function=OPENER, follow=configs, merge=configs)
    clock = waiting(job, 2)

    original_get = red.get

    def get(path: str) -> object:
        if path.endswith(":release-follow/other") or path.endswith("/pulls/6"):
            return green.get(path)
        return original_get(path)

    def sleep(seconds: float) -> None:
        clock.sleep(seconds)
        if clock.read() == 120:
            green.pull["mergeable_state"] = "clean"

    red.get, job.sleep = get, sleep
    assert run(job, "test") == 1
    reported = lines(capsys)
    assert [(line["config"], line["outcome"]) for line in reported] == [
        (CONFIG[0], "pull_open"), (other, "pull_open"), (CONFIG[0], "failed"), (other, "merged")]
    assert reported[-2]["reason"] == "not_merged_in_time"
    assert asked == [(6, "g" * 40)]
    assert clock.read() == 120


@pytest.mark.parametrize("refuses_again", [False, True])
@pytest.mark.parametrize("checks_finish_at", [0, 60])
def test_a_refused_merge_is_tried_again(
        tmp_path: Path, capsys: pytest.CaptureFixture[str], refuses_again: bool, checks_finish_at: int) -> None:
    github = proposal("blocked" if checks_finish_at else "clean", THIS)
    job = follower(tmp_path, github, [], merge=CONFIG)
    clock = waiting(job, 1 + checks_finish_at // 60)

    def sleep(seconds: float) -> None:
        clock.sleep(seconds)
        github.pull["mergeable_state"] = "clean"

    job.sleep = sleep
    attempts: list[tuple[int, str, float]] = []

    def merge(number: int, head: str) -> bool:
        attempts.append((number, head, clock.read()))
        return len(attempts) > 1 and not refuses_again

    job.merge_pull = merge
    assert run(job, "test") == refuses_again
    assert attempts == [(5, HEAD, checks_finish_at), (5, HEAD, checks_finish_at + 60)]
    *_, retry, last = lines(capsys)
    assert retry["outcome"] == "merge_refused"
    assert last["outcome"] == ("failed" if refuses_again else "merged")
    assert last.get("reason") == ("pull_not_merged" if refuses_again else None)


@pytest.mark.parametrize("label_seconds", [0, 1])
def test_the_last_look_is_at_the_deadline(
        tmp_path: Path, capsys: pytest.CaptureFixture[str], label_seconds: int) -> None:
    github = proposal("blocked", THIS)
    asked: list[object] = []
    job = follower(tmp_path, github, asked, merge=CONFIG)
    clock = waiting(job, 2)
    original_get, original_post = github.get, github.post
    looks: list[float] = []

    def get(path: str) -> object:
        if path.endswith("/pulls/5") and clock.read() >= 120:
            github.pull["mergeable_state"] = "clean"
        if "pulls?state=open&" in path:
            looks.append(clock.read())
        return original_get(path)

    def post(path: str, body: Json) -> object:
        if label_seconds:
            clock.sleep(label_seconds)
        return original_post(path, body)

    github.get, github.post = get, post
    assert run(job, "test") == bool(label_seconds)
    assert looks == [0, 60, 120]
    assert asked == ([] if label_seconds else [(5, HEAD)])
    assert lines(capsys)[-1].get("reason") == ("not_merged_in_time" if label_seconds else None)


def test_a_pull_closed_after_listing_is_not_merged_or_waited_for(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    github = proposal("blocked", THIS)
    asked: list[object] = []
    job = follower(tmp_path, github, asked, merge=CONFIG)
    clock = waiting(job, 2)
    original_get = github.get

    def get(path: str) -> object:
        if path.endswith("/pulls/5") and clock.read() == 60:
            github.pull.update(state="closed", mergeable_state="clean")
        return original_get(path)

    github.get = get
    assert run(job, "test") == 0
    assert [line["outcome"] for line in lines(capsys)] == ["pull_open", "pull_closed"]
    assert clock.read() == 60
    assert not asked and not github.written


def test_a_partial_pull_reply_is_not_treated_as_somebody_elses_commit(
        tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    github = proposal("blocked", THIS)
    asked: list[object] = []
    job = follower(tmp_path, github, asked, merge=CONFIG)
    waiting(job, 2)
    original_get = github.get

    def get(path: str) -> object:
        if "pulls?state=open&" in path:
            del github.pull["commits"]
        return original_get(path)

    github.get = get
    assert run(job, "test") == 1
    assert lines(capsys)[-1]["reason"] == "answer_malformed"
    assert not asked and not github.written


def test_somebody_elses_commit_is_not_waited_for(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    github = proposal("clean", THIS, committer="someone")
    asked: list[object] = []
    job = follower(tmp_path, github, asked, merge=CONFIG)
    clock = waiting(job, 3)

    assert run(job, "test") == 0
    assert [line["outcome"] for line in lines(capsys)] == ["pull_open", "left_alone"]
    assert clock.read() == 0
    assert not asked and not github.written


def test_dry_run_with_wait_does_not_poll_or_write(
        tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch) -> None:
    github = proposal("clean", THIS)
    job = follower(tmp_path, github, [], merge=CONFIG)
    clock = waiting(job, 1)

    def make_follower(*args: object, wait_minutes: int, dry_run: bool, **kwargs: object) -> Follower:
        assert wait_minutes == job.wait_minutes
        job.dry_run = dry_run
        return job
    settings = tmp_path / "release-follow.yaml"
    _ = settings.write_text(job.settings.model_dump_json())
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GITHUB_REPOSITORY", job.repository)
    monkeypatch.setenv("GITHUB_SHA", job.base_sha)
    monkeypatch.setenv("GITHUB_TOKEN", "test")
    monkeypatch.setattr(release_follow, "Follower", make_follower)

    assert release_follow.main(["--config", str(settings), "--wait-minutes", "1", "--dry-run"]) == 0
    assert [line["outcome"] for line in lines(capsys)] == ["would_merge"]
    assert clock.read() == 0
    assert not any("pulls?state=open&" in path for path in github.reads)
    assert not github.written


@pytest.mark.parametrize("value", ["-1", "1.5", "unreadable-minutes"])
def test_an_invalid_wait_is_refused_without_echoing_it(value: str, capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        _ = release_follow.main(["--config", "unused.yaml", "--wait-minutes", value])
    assert stopped.value.code == 2
    assert value not in capsys.readouterr().err


def test_a_refused_merge_fails_the_run(tmp_path: Path, capsys) -> None:
    refusing = follower(tmp_path, proposal("clean", THIS), [], merge=CONFIG)
    refusing.merge_pull = lambda pull, head: False
    assert run(refusing, "test") == 1
    assert json.loads(capsys.readouterr().out)["reason"] == "pull_not_merged"


@pytest.mark.parametrize(("title", "expected"), [(OLDER, "declined"), (f"replaced by: {THIS}", "opened")])
def test_only_a_version_that_a_person_closed_is_declined(tmp_path: Path, capsys, title: str, expected: str) -> None:
    closed: Json = {"number": 6, "state": "closed", "merged_at": None, "title": title, "head": {"sha": "d" * 40}}
    github = FakeGitHub(pulls=(closed,), commits={"d" * 40: THIS})
    line, _ = outcome(tmp_path, github, capsys)
    assert line["outcome"] == expected


def test_a_proposal_is_opened_and_merged_by_the_function_that_the_settings_name(
        monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    asked = ["--function", "opener", "--region", "here"]
    calls: list[list[str]] = []

    def invoke(argv: list[str]) -> int:
        calls.append(argv)
        print('{"outcome": "ok", "raw": "function reply"}')
        return 0

    monkeypatch.setattr(agent_pr_lambda, "main", invoke)
    settings = Settings(follow=CONFIG, agent_pr_function=OPENER)
    assert request_open(settings, "example/config")("branch", "Title", "Body") and request_merge(settings, "example/config")(5, HEAD)
    assert calls[0][:-1] == [*asked, "open", "--repo", "config", "--head", "branch", "--title", "Title", "--body-file"]
    assert calls[1] == [*asked, "merge", "--repo", "config", "--pull", "5", "--head", HEAD]
    assert not capsys.readouterr().out


def test_post_releases_order_after_their_base_and_before_the_next_version() -> None:
    assert (release_follow.version_key("0.0.2")
            > release_follow.version_key("0.0.1.post45")
            > release_follow.version_key("0.0.1.post9")
            > release_follow.version_key("0.0.1"))


def test_a_post_release_pin_is_offered_the_newer_post_release(tmp_path: Path, capsys) -> None:
    github = FakeGitHub(releases=(
        {"tag_name": "v0.0.1.post45", "draft": False, "prerelease": False,
         "published_at": "2026-12-23T00:00:00Z",
         "assets": [{"name": "host.lock", "digest": f"sha256:{hashlib.sha256(NEW).hexdigest()}"}]},
        {"tag_name": "v0.0.1.post9", "draft": False, "prerelease": False,
         "published_at": "2026-12-01T00:00:00Z", "assets": [{"name": "host.lock"}]},
    ))
    line, asked = outcome(tmp_path, github, capsys, version="0.0.1.post9")
    assert (line["outcome"], asked) == ("opened", ["chore(example): follow release 0.0.1.post45"])


def test_a_release_candidate_is_still_refused() -> None:
    with pytest.raises(release_follow.Failed) as refused:
        _ = release_follow.version_key("0.0.1rc1")
    assert refused.value.reason == "version_not_numeric"
