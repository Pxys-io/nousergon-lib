"""Open a pull request that moves a release pin when the product it follows has published a newer release.

    python -m nousergon_lib.release_follow --config release-follow.yaml [--wait-minutes N] [--dry-run]

Run at the root of a checkout of the configuration repository, with ``GITHUB_TOKEN``, ``GITHUB_REPOSITORY``
(``owner/name``) and ``GITHUB_SHA`` (the checked-out commit) set, as GitHub Actions sets them. The settings file
(:class:`Settings`) lists the product configuration files whose pins may move; nothing else is touched.

Each file's ``deploy:`` section is read with :func:`nousergon_lib.host_deploy.load`, so the lock source has one
home, the same one the deployer reads:

* ``lock_asset``: the newest published, non-prerelease GitHub release of the repository that the section's
  ``release_url_template`` downloads from. Its lock is fetched from that template filled in and hashed.
* ``lock_path``: the newest release of ``package`` on PyPI. The lock file is compiled again with the ``uv pip
  compile`` command its own header records, with only the package's version changed, and hashed.

The optional ``versions`` mapping limits each named file to versions matching its case-sensitive shell pattern
(e.g. ``0.0.1.post*``), including when counting time behind. No matching published release is a failure.

When the pin is behind, the release line (``version`` and ``lock_sha256``; every other key kept) and, for a
``lock_path``, the lock are committed to ``release-follow/<product>`` from ``GITHUB_SHA`` through the REST git
data API, and the operator's agent-pr function (:mod:`nousergon_lib.agent_pr_lambda`) is asked to open
the pull request.
Each product has that one branch and at most one open pull request. A run looks for newer releases, opens
proposals and asks the same function to merge green proposals for files listed under ``merge`` at their exact
commits. Other green proposals stand until a person merges them. A proposal that isn't green an hour after it was
opened gives way to a new pull request, whatever the reason: a failure that passes the next time, a base that
moved, checks that never started. It is never updated in place, because GitHub holds back the checks of a push
made with a workflow's own token until a person approves them. One that holds somebody else's commit is left to
that person. A version whose pull request a person closed unmerged is not offered again.

With ``--wait-minutes N``, the same run looks after its normal work at the open proposals for files listed under
``merge``, once a minute by the monotonic clock, with a final look at the deadline. It merges its own green
proposals at their exact commits, retries a refused merge at the next look, stops when none is open, and never
merges after the last look. A proposal still open at the deadline fails with ``not_merged_in_time``, or
``pull_not_merged`` if its merge was refused on the last look. Each look logs a product only when its outcome
changes. The default is not to wait; ``--dry-run`` never waits or writes.

Fail closed: an unreadable file, a release without its lock, a lock that does not match GitHub's digest or the pin,
or a pin still behind ``max_behind_hours`` after the first newer release was published is ``failed`` with a fixed
reason code, never ``current``. Each processed product logs one JSON line; the exit status is 1 when any failed.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import math
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.parse
from collections.abc import Callable, Mapping, Sequence
from contextlib import redirect_stdout
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Annotated, Final, Protocol, cast

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from nousergon_lib import agent_pr_lambda, host_deploy
from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.github_http import api_json
from nousergon_lib.host_release import Refused, download, release_asset_url
from nousergon_lib.merge_policy import COMPLEXITY_LABEL_PREFIX
from nousergon_lib.yaml_strict import safe_load_unique

COMPONENT: Final = "release-follow"
BRANCH_PREFIX: Final = "release-follow/"
#: PyPI's JSON API (https://docs.pypi.org/api/json/), the index `uv pip compile` resolves from by default.
PYPI_JSON: Final = "https://pypi.org/pypi/{package}/json"
#: A backstop on release pages read to find when a pin fell behind: 1,000 releases.
MAX_RELEASE_PAGES: Final = 10
RELEASE_LINE: Final = re.compile(r"^(?P<lead>[ \t]*release:[ \t]*)(?P<body>\{.*?\})[ \t]*$", re.MULTILINE)
#: PEP 440 post releases only: digits and dots, then optionally `.post` and a number. Other PEP 440 forms
#: (pre-releases, dev releases, local versions) are refused.
VERSION: Final = re.compile(r"(?P<release>[0-9]+(?:\.[0-9]+)*)(?:\.post(?P<post>[0-9]+))?")

#: Starts the title of a proposal this follower closed. One closed under any other title was declined by a person.
REPLACED: Final = "replaced by: "
#: How often, and how far apart, a pull request is read until GitHub says whether it can merge.
MERGEABLE_READS: Final = 6
MERGEABLE_SECONDS: Final = 5
SECONDS_PER_MINUTE: Final = 60
#: A pull request opened more recently than this may still be under test.
TESTING: Final = timedelta(hours=1)
LOW: Final = f"{COMPLEXITY_LABEL_PREFIX}low"

Json = dict[str, object]
FetchJson = Callable[[str], object]
Fetch = Callable[[str], bytes]
Compile = Callable[[Path, Path, str, str], bytes]
OpenPull = Callable[[str, str, str], bool]
MergePull = Callable[[int, str], bool | str]


class Failed(Exception):
    """This product's follow stops here. ``reason`` is a fixed code, safe to log."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class MergeRefused(Failed):
    """The agent-pr function refused a merge, which may succeed when tried again later."""

    def __init__(self) -> None:
        super().__init__("pull_not_merged")


class Function(BaseModel):
    """The operator's agent-pr function, which the job's own role may invoke."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str
    region: str


class Settings(BaseModel):
    """The settings file: which pins may move, and how long one may stay behind."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    #: The agent-pr function, which opens and merges pull requests as the GitHub App.
    agent_pr_function: Function
    #: Hours after the first newer release was published that a pin may still be behind before the run fails.
    max_behind_hours: Annotated[float, Field(gt=0)] = 24
    #: Configuration files, relative to the repository root, whose `deploy.release` line may move.
    follow: Annotated[tuple[str, ...], Field(min_length=1)]
    #: Those of `follow` whose green pull requests the follower may merge. The others wait for a person.
    merge: tuple[str, ...] = ()
    #: Shell-style version patterns keyed by configuration file in `follow`.
    versions: dict[str, str] = {}

    @model_validator(mode="after")
    def _only_followed_files(self) -> Settings:
        followed = set(self.follow)
        if not followed.issuperset(self.merge):
            raise ValueError("merge names a file that follow does not")
        if not followed.issuperset(self.versions):
            raise ValueError("versions names a file that follow does not")
        return self


class GitHub(Protocol):
    def get(self, path: str) -> object: ...
    def post(self, path: str, body: Json) -> object: ...
    def patch(self, path: str, body: Json) -> object: ...


@dataclass(frozen=True)
class RestGitHub:
    token: str

    def get(self, path: str) -> object:
        return api_json("GET", path, self.token)[0]

    def post(self, path: str, body: Json) -> object:
        return api_json("POST", path, self.token, body)[0]

    def patch(self, path: str, body: Json) -> object:
        return api_json("PATCH", path, self.token, body)[0]


@dataclass(frozen=True)
class Newest:
    version: str
    lock: bytes
    #: When the first release newer than the pin was published; None when the pin is current.
    behind_since: datetime | None


def version_key(version: str) -> tuple[tuple[int, ...], int]:
    found = VERSION.fullmatch(version)
    if not found:
        raise Failed("version_not_numeric")
    release = tuple(int(part) for part in found["release"].split("."))
    post = found["post"]
    return release, int(post) if post is not None else -1


def _obj(value: object) -> Json:
    if not isinstance(value, dict):
        raise Failed("answer_malformed")
    return cast(Json, value)


def _rows(value: object) -> list[Json]:
    if not isinstance(value, list):
        raise Failed("answer_malformed")
    return [_obj(row) for row in cast(list[object], value)]


def _when(value: object) -> datetime:
    if not isinstance(value, str):
        raise Failed("answer_malformed")
    return datetime.fromisoformat(value)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ── the newest release ───────────────────────────────────────────────────────


def github_release_repo(template: str, package: str) -> tuple[str, re.Pattern[str]]:
    """The ``owner/name`` a release URL template downloads from, and its tag as a pattern on the version."""
    filled = template.format(package=package, version="{version}", asset="{asset}")
    found = re.fullmatch(r"https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)/releases/download/([^/]*)/\{asset\}",
                         filled)
    if not found or found[2].count("{version}") != 1:
        raise Failed("release_url_template_not_a_github_release")
    before, _, after = found[2].partition("{version}")
    return found[1], re.compile(re.escape(before) + r"(?P<version>.+)" + re.escape(after))


def _matches_version(version: str, pattern: str | None) -> bool:
    return VERSION.fullmatch(version) is not None and (pattern is None or fnmatchcase(version, pattern))


def newest_github(github: GitHub, deploy: host_deploy.Deploy, fetch: Fetch, *, pattern: str | None = None) -> Newest:
    repo, tag = github_release_repo(deploy.release_url_template, deploy.package)
    pinned = version_key(deploy.release.version)
    published: dict[str, Json] = {}
    for page in range(1, MAX_RELEASE_PAGES + 1):
        rows = _rows(github.get(f"/repos/{repo}/releases?per_page=100&page={page}"))
        for release in rows:
            match = tag.fullmatch(str(release.get("tag_name")))
            if release.get("draft") or release.get("prerelease") or not match or not _matches_version(match["version"], pattern):
                continue
            published[match["version"]] = release
        if not rows or any(version_key(version) <= pinned for version in published):
            break
    if not published:
        raise Failed("no_published_release")
    version = max(published, key=version_key)
    assets = {str(asset.get("name")): asset for asset in _rows(published[version].get("assets"))}
    if deploy.lock_asset not in assets:
        raise Failed("release_without_lock")
    lock = fetch(release_asset_url(deploy.release_url_template, deploy.package, version, deploy.lock_asset))
    digest = assets[deploy.lock_asset].get("digest")
    if isinstance(digest, str) and digest != f"sha256:{sha256(lock)}":
        raise Failed("lock_differs_from_github_digest")
    newer = [release for name, release in published.items() if version_key(name) > pinned]
    since = min((_when(release.get("published_at")) for release in newer), default=None)
    return Newest(version, lock, since)


def newest_pypi(deploy: host_deploy.Deploy, root: Path, fetch_json: FetchJson, compile_lock: Compile, *,
                pattern: str | None = None) -> Newest:
    assert deploy.lock_path is not None  # noqa: S101 -- host_deploy.LockSource takes exactly one lock source
    project = _obj(fetch_json(PYPI_JSON.format(package=urllib.parse.quote(deploy.package))))
    uploaded: dict[str, datetime] = {}
    for name, files in _obj(project.get("releases")).items():
        live = [row for row in _rows(files) if not row.get("yanked")]
        if live and _matches_version(name, pattern):
            uploaded[name] = min(_when(row.get("upload_time_iso_8601")) for row in live)
    if not uploaded:
        raise Failed("no_published_release")
    version, pinned = max(uploaded, key=version_key), version_key(deploy.release.version)
    since = min((when for name, when in uploaded.items() if version_key(name) > pinned), default=None)
    if since is None:
        return Newest(version, (root / deploy.lock_path).read_bytes(), None)
    return Newest(version, compile_lock(root, deploy.lock_path, deploy.package, version), since)


def compile_lock(root: Path, lock_path: Path, package: str, version: str) -> bytes:
    """The lock compiled again by the `uv pip compile` command its header records, from the one requirement it
    was compiled from with only the version changed. The current lock is the output file, so uv keeps every
    other pin it can (uv's ``--upgrade`` is off)."""
    text = (root / lock_path).read_text(encoding="utf-8")
    header = next((line[1:].strip() for line in text.splitlines()[:5] if line.startswith("#    uv ")), "")
    argv = shlex.split(header)
    out = argv.index("-o") + 1 if "-o" in argv else 0
    if argv[:1] != ["uv"] or "compile" not in argv or argv[-1] != "-" or not out or argv[out] != lock_path.as_posix():
        raise Failed("lock_header_not_uv_compile_from_stdin")
    wanted = re.sub(r"[-_.]+", "-", package).lower()
    requirement = next((f"{found[1]}{(found[2] or '').replace(' ', '')}=={version}"
                        for found in re.finditer(r"^([A-Za-z0-9][A-Za-z0-9_.-]*)(\[[^\]]*\])?==\S+", text, re.MULTILINE)
                        if re.sub(r"[-_.]+", "-", found[1]).lower() == wanted), None)
    if requirement is None:
        raise Failed("lock_names_no_package")
    uv = shutil.which("uv")
    if uv is None:
        raise Failed("uv_not_installed")
    with tempfile.TemporaryDirectory() as work:
        target = Path(work) / lock_path
        target.parent.mkdir(parents=True, exist_ok=True)
        _ = shutil.copyfile(root / lock_path, target)
        done = subprocess.run([uv, *argv[1:]], input=requirement + "\n", cwd=work, text=True,
                              env={**os.environ, "UV_NO_CACHE": "1"},  # a cached index may not list a new release
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False, timeout=600)
        if done.returncode:
            raise Failed(f"uv_compile_exited_{done.returncode}")
        return target.read_bytes()


# ── the pin ──────────────────────────────────────────────────────────────────


def moved_release_line(text: str, version: str, lock_sha256: str) -> str:
    """The file with only its `release:` line's version and lock_sha256 changed. The line must be one JSON object
    written as this writes it, so nothing else on it is reformatted."""
    found = list(RELEASE_LINE.finditer(text))
    if len(found) != 1:
        raise Failed("release_line_not_found_once")
    try:
        release = _obj(json.loads(found[0]["body"]))
    except json.JSONDecodeError:
        raise Failed("release_line_not_json") from None
    if json.dumps(release, separators=(", ", ": ")) != found[0]["body"]:
        raise Failed("release_line_not_canonical_json")
    release |= {"version": version, "lock_sha256": lock_sha256}
    line = found[0]["lead"] + json.dumps(release, separators=(", ", ": "))
    return text[: found[0].start()] + line + text[found[0].end():]


def _load(path: Path, text: str | None = None) -> host_deploy.Deploy:
    """The deploy section, tolerating keys a newer lib version knows: they belong to the product."""
    if text is None:
        return host_deploy.load(path, other_release=True)
    with tempfile.TemporaryDirectory() as work:
        copy = Path(work) / path.name
        _ = copy.write_text(text, encoding="utf-8")
        return host_deploy.load(copy, other_release=True)


# ── one product ──────────────────────────────────────────────────────────────


@dataclass
class Follower:
    settings: Settings
    root: Path
    repository: str
    base_sha: str
    github: GitHub
    fetch: Fetch = download
    fetch_json: FetchJson = lambda url: cast(object, json.loads(download(url)))
    compile_lock: Compile = compile_lock
    open_pull: OpenPull | None = None
    merge_pull: MergePull | None = None
    dry_run: bool = False
    now: datetime | None = None
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], float] = time.monotonic
    wait_minutes: float = 0

    @property
    def waiting(self) -> bool:
        return self.wait_minutes > 0 and not self.dry_run

    def load(self, config: str) -> host_deploy.Deploy:
        try:
            return _load(self.root / config)
        except (Refused, OSError):
            raise Failed("config_unreadable") from None

    def follow(self, config: str) -> Json:
        return self.follow_product(config)[0]

    def follow_product(self, config: str) -> tuple[Json, bool, bool, bool]:
        """The product's line, whether it has an open own proposal to wait for, whether a merge was just
        refused while waiting, and whether the merge is already queued."""
        deploy = self.load(config)
        result: Json = {"product": deploy.product, "pinned": deploy.release.version}
        branch = f"{BRANCH_PREFIX}{deploy.product}"
        pattern = self.settings.versions.get(config)
        if deploy.lock_path is None:
            newest = newest_github(self.github, deploy, self.fetch, pattern=pattern)
        else:
            newest = newest_pypi(deploy, self.root, self.fetch_json, self.compile_lock, pattern=pattern)
        result["newest"] = newest.version
        if newest.behind_since is None:
            if sha256(newest.lock) != deploy.release.lock_sha256 and newest.version == deploy.release.version:
                raise Failed("pinned_lock_differs")
            return {**result, "outcome": "current"}, False, False, False
        now = self.now or datetime.now(timezone.utc)
        hours = round((now - newest.behind_since).total_seconds() / 3600, 1)
        result |= {"behind_hours": hours, "branch": branch}
        outcome, waitable, just_refused, queued = self.offer(config, deploy, newest, branch, now)
        line = {**result, "outcome": outcome}
        if self.waiting and config in self.settings.merge and waitable:
            return line, True, just_refused, queued
        return self.check_behind(line), False, False, False

    def check_behind(self, line: Json) -> Json:
        hours = line.get("behind_hours")
        if (line["outcome"] not in ("failed", "merged")
                and isinstance(hours, (int, float)) and hours > self.settings.max_behind_hours):
            return {**line, "outcome": "failed", "reason": "behind_too_long", "pull": line["outcome"]}
        return line

    def offer(self, config: str, deploy: host_deploy.Deploy, newest: Newest, branch: str, now: datetime
              ) -> tuple[str, bool, bool, bool]:
        """``declined``, ``pull_open``, ``merged``, ``opened`` or ``replaced``; in a dry run ``would_`` and the act.
        Also says whether the product has an own open proposal to wait for, whether a merge was just refused, and
        whether its merge is queued.

        One branch and at most one open pull request per product, like Renovate's branch per dependency, so two
        proposals never race for the same line. A person who closed the proposal for a version without merging it
        declined that version; a later version is offered again.
        """
        title = f"chore({deploy.product}): follow release {newest.version}"
        api = f"/repos/{self.repository}"
        pulls = self.pulls(branch, state="all")
        # What a closed proposal offered is read from its own head commit, which never changes.
        if any(self.proposes(_obj(pull.get("head")).get("sha")) == title for pull in pulls
               if pull.get("state") == "closed" and not pull.get("merged_at")
               and not str(pull.get("title")).startswith(REPLACED)):
            return "declined", False, False, False
        number = self.open_number(pulls)
        if number is not None:
            pull = self.read_pull(number)
            head = _obj(pull.get("head")).get("sha")
            if not isinstance(head, str) or not head:
                raise Failed("answer_malformed")
            if not self.own(pull, head):
                return "pull_open", False, False, False  # somebody else's commit is left alone, never waited for
            if pull.get("mergeable_state") == "clean":
                if config not in self.settings.merge:
                    return "pull_open", False, False, False
                try:
                    result = self.merge(pull, head)
                except MergeRefused:
                    if not self.waiting:
                        raise
                    return "pull_open", True, True, False
                if result == "merged":
                    return "merged", False, False, False
                if result == "would_merge":
                    return "would_merge", False, False, False
                if result == "enqueued":
                    return "pull_open", self.waiting, False, True
                raise Failed("answer_malformed")
            if pull.get("mergeable") is None or now - _when(pull.get("created_at")) < TESTING:
                return "pull_open", config in self.settings.merge, False, False  # GitHub did not say, or not yet
        files = {config: moved_release_line((self.root / config).read_text(encoding="utf-8"), newest.version,
                                            sha256(newest.lock))}
        moved = _load(self.root / config, files[config])
        if (moved.release.version, moved.release.lock_sha256) != (newest.version, sha256(newest.lock)):
            raise Failed("moved_line_does_not_read_back")
        if deploy.lock_path is not None:
            files[deploy.lock_path.as_posix()] = newest.lock.decode("utf-8")
        if self.dry_run:
            return ("would_open" if number is None else "would_replace"), False, False, False
        commit_sha = self.commit(files, title)
        if number is not None:
            _ = self.github.patch(f"{api}/pulls/{number}",
                                  {"state": "closed", "title": f"{REPLACED}{title}"})
        refs = _rows(self.github.get(f"{api}/git/matching-refs/heads/{branch}"))
        if any(ref.get("ref") == f"refs/heads/{branch}" for ref in refs):
            # The branch belongs to this follower alone; it is rebuilt on the current base, never merged into.
            _ = self.github.patch(f"{api}/git/refs/heads/{branch}", {"sha": commit_sha, "force": True})
        else:
            _ = self.github.post(f"{api}/git/refs", {"ref": f"refs/heads/{branch}", "sha": commit_sha})
        if self.open_pull is None or not self.open_pull(branch, title, self.body(config, deploy, newest)):
            raise Failed("pull_not_opened")
        return ("opened" if number is None else "replaced"), config in self.settings.merge, False, False

    def look(self, config: str, branch: str, *, deadline: float, queued: bool = False) -> str | None:
        """The outcome that ends waiting, or ``None`` while our own proposal is still open and not merged."""
        number = self.open_number(self.pulls(branch, state="open"))
        if number is None:
            return "closed"
        pull = self.read_pull(number, reads=1)
        if pull.get("number") != number or pull.get("state") not in ("open", "closed"):
            raise Failed("answer_malformed")
        if pull.get("state") == "closed":
            return "closed"
        head = _obj(pull.get("head")).get("sha")
        if not isinstance(head, str) or not head:
            raise Failed("answer_malformed")
        if not self.own(pull, head):
            return "pull_open"  # somebody else's commit: left alone, not waited for
        if pull.get("mergeable_state") != "clean" or queued:
            return None
        return self.merge(pull, head, deadline=deadline)

    def pulls(self, branch: str, *, state: str) -> list[Json]:
        owner = self.repository.split("/")[0]
        head = urllib.parse.quote(branch, safe="/")
        return _rows(self.github.get(f"/repos/{self.repository}/pulls?state={state}&per_page=100&head={owner}:{head}"))

    @staticmethod
    def open_number(pulls: list[Json]) -> int | None:
        for pull in pulls:
            if pull.get("state") == "closed":
                continue
            number = pull.get("number")
            if pull.get("state") != "open" or type(number) is not int:
                raise Failed("answer_malformed")
            return number
        return None

    def read_pull(self, number: int, *, reads: int = MERGEABLE_READS) -> Json:
        """The pull request once GitHub has worked out whether it can merge. It forgets that whenever the base moves,
        and only a read starts the work, so the first answer after a quiet time is always ``null``. A dry run reads
        once and never waits."""
        path = f"/repos/{self.repository}/pulls/{number}"
        pull = _obj(self.github.get(path))
        for _ in range(0 if self.dry_run else reads - 1):
            if pull.get("mergeable") is not None:
                break
            self.sleep(MERGEABLE_SECONDS)
            pull = _obj(self.github.get(path))
        return pull

    def own(self, pull: Json, head: object) -> bool:
        """Whether the pull request holds one commit and GitHub signed it for this workflow's token, as
        :meth:`commit` leaves it. An amended or pushed commit has another committer: it is neither merged nor replaced."""
        commit = _obj(self.github.get(f"/repos/{self.repository}/commits/{head}"))
        verification = _obj(_obj(commit.get("commit")).get("verification"))
        count, verified = pull.get("commits"), verification.get("verified")
        if type(count) is not int or type(verified) is not bool:
            raise Failed("answer_malformed")
        signed_by: list[str] = []
        for role in ("author", "committer"):
            login = _obj(commit.get(role)).get("login")
            if not isinstance(login, str) or not login:
                raise Failed("answer_malformed")
            signed_by.append(login)
        return count == 1 and verified and signed_by == ["github-actions[bot]", "web-flow"]

    def merge(self, pull: Json, head: str, *, deadline: float | None = None) -> str | None:
        if self.dry_run:
            return "would_merge"

        def late() -> bool:
            return deadline is not None and self.clock() > deadline

        if late():
            return None
        number = pull.get("number")
        # The workflow asks for a review of anything not labelled low.
        _ = self.github.post(f"/repos/{self.repository}/issues/{number}/labels", {"labels": [LOW]})
        if late():
            return None
        result = self.merge_pull(number, head) if self.merge_pull is not None and isinstance(number, int) else False
        if result is True or result == "merged":
            return "merged"
        if result == "enqueued":
            return "enqueued"
        raise MergeRefused()

    def proposes(self, sha: object) -> str | None:
        """The first line of a proposal commit's message: the version it proposes, fixed for good with the commit."""
        if not isinstance(sha, str):
            raise Failed("answer_malformed")
        message = _obj(self.github.get(f"/repos/{self.repository}/git/commits/{sha}")).get("message")
        return str(message).splitlines()[0] if isinstance(message, str) and message else None

    def commit(self, files: Mapping[str, str], message: str) -> str:
        api = f"/repos/{self.repository}/git"
        base_tree = _obj(_obj(self.github.get(f"{api}/commits/{self.base_sha}")).get("tree")).get("sha")
        entries: list[object] = [{"path": path, "mode": "100644", "type": "blob", "content": content}
                                 for path, content in files.items()]
        tree = _obj(self.github.post(f"{api}/trees", {"base_tree": base_tree, "tree": entries})).get("sha")
        sha = _obj(self.github.post(f"{api}/commits", {"message": message, "tree": tree,
                                                       "parents": [self.base_sha]})).get("sha")
        if not isinstance(sha, str):
            raise Failed("answer_malformed")
        return sha

    def body(self, config: str, deploy: host_deploy.Deploy, newest: Newest) -> str:
        source = (f"`{deploy.lock_path}`, compiled again by its header's command" if deploy.lock_path is not None
                  else f"release asset `{deploy.lock_asset}`")
        return (f"Moves the release pin in `{config}` from {deploy.release.version} to {newest.version}.\n\n"
                f"The lock is {source}; its sha256 is `{sha256(newest.lock)}`. Only `version` and `lock_sha256` "
                f"change on the release line. This repository's checks install and qualify the new release.\n\n"
                "Opened by `nousergon_lib.release_follow`.\n")


# ── command line ─────────────────────────────────────────────────────────────


def ask(settings: Settings, repository: str, action: str, *request: str) -> Json | None:
    """Ask for one action as the GitHub App and wait for the answer. A merge that is not green or on a red line is
    refused. Only a successful answer is returned, without printing the function's raw response."""
    given = [action, "--repo", repository.split("/")[1], *request]
    function = settings.agent_pr_function
    out = io.StringIO()
    with redirect_stdout(out):
        code = agent_pr_lambda.main(["--function", function.name, "--region", function.region, *given])
    lines = out.getvalue().splitlines()
    if code != 0 or not lines:
        return None
    try:
        answer = _obj(json.loads(lines[-1]))
    except (json.JSONDecodeError, Failed):
        return None
    if answer.get("outcome") != "ok":
        return None
    return answer


def request_open(settings: Settings, repository: str) -> OpenPull:
    def opened(branch: str, title: str, body: str) -> bool:
        with tempfile.NamedTemporaryFile("w", suffix=".md", encoding="utf-8") as file:
            _ = file.write(body)
            file.flush()
            answer = ask(settings, repository, "open", "--head", branch, "--title", title,
                         "--body-file", file.name)
            return answer is not None

    return opened


def request_merge(settings: Settings, repository: str) -> MergePull:
    def merged(pull: int, head: str) -> bool | str:
        answer = ask(settings, repository, "merge", "--pull", str(pull), "--head", head)
        if answer is None:
            return False
        state = answer.get("state")
        if state == "enqueued":
            return "enqueued"
        if state in ("merged", None):
            return "merged"
        return False

    return merged


@dataclass
class Waiting:
    line: Json
    skip_first: bool = False
    queued: bool = False


def report(run_id: str, config: str, line: Json) -> None:
    print(json.dumps({"component": COMPONENT, "run_id": run_id, "step": "follow", "config": config, **line},
                     sort_keys=True), flush=True)


def wait_line(follower: Follower, config: str, previous: Json, *, deadline: float, final: bool,
              queued: bool) -> tuple[Json, bool, bool]:
    """The line for this look, whether the product stays pending, and whether its merge is queued."""
    product = previous.get("product") or follower.load(config).product
    branch = f"{BRANCH_PREFIX}{product}"
    try:
        outcome = follower.look(config, branch, deadline=deadline, queued=queued)
    except MergeRefused:
        if final or follower.clock() > deadline:
            raise
        outcome = None
    finished = follower.clock()
    # A merge started in time counts; a late read cannot tell us what was open at the deadline.
    if outcome == "enqueued":
        if final or finished > deadline:
            raise Failed("not_merged_in_time")
        line: Json = {"product": product, "branch": branch, "outcome": "pull_open"}
        stays, is_queued = True, True
    elif outcome == "merged":
        line = {"product": product, "branch": branch, "outcome": "merged"}
        stays, is_queued = False, False
    elif outcome is None:
        if final or finished > deadline:
            raise Failed("not_merged_in_time")
        line = {"product": product, "branch": branch, "outcome": "pull_open"}
        stays, is_queued = True, queued
    else:
        if not final and finished > deadline:
            raise Failed("not_merged_in_time")
        line = {"product": product, "branch": branch, "outcome": outcome}
        stays, is_queued = False, False
    if "behind_hours" in previous:
        line["behind_hours"] = previous["behind_hours"]
    return line, stays, is_queued


def fail_pending(run_id: str, pending: dict[str, Waiting], reason: str) -> bool:
    failed = False
    for config, entry in tuple(pending.items()):
        del pending[config]
        line: Json = {"outcome": "failed", "reason": reason}
        if (line["outcome"], line["reason"]) != (entry.line["outcome"], entry.line.get("reason")):
            report(run_id, config, line)
        failed = True
    return failed


def wait(follower: Follower, run_id: str, pending: dict[str, Waiting]) -> bool:
    start = follower.clock()
    deadline = start + follower.wait_minutes * SECONDS_PER_MINUTE
    look_time = start
    failed = False
    while pending:
        now = follower.clock()
        if look_time > now:
            follower.sleep(look_time - now)
        # A sleep may return at or after its target; a look at or past the deadline is the final one.
        final = look_time >= deadline or follower.clock() >= deadline
        if not final and follower.clock() > deadline:
            failed |= fail_pending(run_id, pending, "not_merged_in_time")
            break
        for config, entry in tuple(pending.items()):
            if not final and follower.clock() > deadline:
                failed |= fail_pending(run_id, pending, "not_merged_in_time")
                break
            if not final and entry.skip_first and look_time == start:
                continue
            try:
                line, stays, queued = wait_line(
                    follower, config, entry.line, deadline=deadline, final=final, queued=entry.queued)
            except Failed as stop:
                line, stays, queued = cast(Json, {"outcome": "failed", "reason": stop.reason}), False, False
            except Exception as exc:  # noqa: BLE001 -- its text can hold a URL or a token; the location is enough
                line, stays, queued = cast(Json, {"outcome": "failed", "reason": failure_location(exc)}), False, False
            if stays:
                pending[config] = Waiting(line, queued=queued)
            else:
                del pending[config]
                line = follower.check_behind(line)
            if (line["outcome"], line.get("reason")) != (entry.line["outcome"], entry.line.get("reason")):
                report(run_id, config, line)
            failed |= line["outcome"] == "failed"
        if not pending:
            break
        if final:
            failed |= fail_pending(run_id, pending, "not_merged_in_time")
            break
        now = follower.clock()
        if now > deadline:
            failed |= fail_pending(run_id, pending, "not_merged_in_time")
            break
        minute = math.floor((now - start) / SECONDS_PER_MINUTE) + 1
        next_time = min(deadline, start + minute * SECONDS_PER_MINUTE)
        look_time = next_time if next_time > look_time else min(deadline, look_time + SECONDS_PER_MINUTE)
    return failed


def run(follower: Follower, run_id: str) -> int:
    failed = False
    pending: dict[str, Waiting] = {}
    for config in follower.settings.follow:
        line: Json
        try:
            line, waitable, just_refused, queued = follower.follow_product(config)
        except Failed as stop:
            line = cast(Json, {"outcome": "failed", "reason": stop.reason})
            waitable, just_refused, queued = False, False, False
        except Exception as exc:  # noqa: BLE001 -- its text can hold a URL or a token; the location is enough
            line = cast(Json, {"outcome": "failed", "reason": failure_location(exc)})
            waitable, just_refused, queued = False, False, False
        failed |= line["outcome"] == "failed"
        report(run_id, config, line)
        if follower.waiting and waitable:
            pending[config] = Waiting(line, just_refused, queued)
    if pending:
        failed |= wait(follower, run_id, pending)
    return 1 if failed else 0


def wait_minutes(value: str) -> float:
    message = "--wait-minutes must be finite and nonnegative"
    try:
        minutes = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(message) from None
    if minutes < 0 or not math.isfinite(minutes * SECONDS_PER_MINUTE):
        raise argparse.ArgumentTypeError(message)
    return minutes


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.release_follow",
                                     description=(__doc__ or "").splitlines()[0])
    _ = parser.add_argument("--config", required=True, type=Path, help="the settings file (Settings)")
    _ = parser.add_argument("--wait-minutes", type=wait_minutes, default=0,
                            help="minutes to wait for proposals to merge")
    _ = parser.add_argument("--dry-run", action="store_true", help="write nothing and open nothing")
    args = parser.parse_args(argv)
    run_id = f"{COMPONENT}:{os.environ.get('GITHUB_RUN_ID', 'local')}"
    try:
        settings = Settings.model_validate(safe_load_unique(Path(args.config).read_text(encoding="utf-8")))
        repository, base_sha = os.environ["GITHUB_REPOSITORY"], os.environ["GITHUB_SHA"]
        token = os.environ["GITHUB_TOKEN"]
    except (OSError, KeyError, ValidationError, ValueError) as exc:
        print(json.dumps({"component": COMPONENT, "run_id": run_id, "step": "settings", "outcome": "failed",
                          "reason": f"settings_unreadable_{type(exc).__name__}"}), flush=True)
        return 1
    follower = Follower(settings, Path.cwd(), repository, base_sha, RestGitHub(token),
                        open_pull=request_open(settings, repository),
                        merge_pull=request_merge(settings, repository), dry_run=args.dry_run,
                        wait_minutes=args.wait_minutes)
    return run(follower, run_id)


if __name__ == "__main__":
    sys.exit(main())
