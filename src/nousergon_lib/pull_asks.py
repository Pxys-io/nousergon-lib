"""List the labelled pull requests ready for their owner's merge.

Read GitHub with GITHUB_TOKEN. Without --publish print the rows and the record.
The command in a row is for the owner to run. This check never writes to GitHub.
"""

from __future__ import annotations

import argparse
import os
import re
from collections import Counter
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from urllib.parse import quote

from pydantic import AwareDatetime, BaseModel, Field, StrictBool, StrictInt

from nousergon_lib.agent_pr import GREEN
from nousergon_lib.fleet_check_result import failure_location
from nousergon_lib.github_http import GITHUB_API, api_json
from nousergon_lib.redline.approval import approved, reviews_of
from nousergon_lib.review_request import Get, Name, Sha, pages
from nousergon_lib.run_check import Measurement, add_arguments, run_check, store_rows

MAX_AGE = timedelta(hours=2)
PAGE = 100


class _Page(BaseModel):
    total_count: StrictInt


class _Search(_Page):
    incomplete_results: StrictBool
    items: list[dict[str, object]]


class _Checks(_Page):
    check_runs: list[dict[str, object]]


class _Hit(BaseModel):
    repository_url: str
    number: StrictInt


class _Label(BaseModel):
    name: Name


class _Head(BaseModel):
    sha: Sha


class _Pull(BaseModel):
    state: Literal["open", "closed"]
    draft: StrictBool
    mergeable: StrictBool | None
    labels: list[_Label]
    head: _Head
    html_url: Name
    title: Name
    body: str | None


class _Check(BaseModel):
    id: StrictInt = Field(gt=0)
    name: Name
    status: Literal["queued", "in_progress", "completed", "waiting", "requested", "pending"]
    conclusion: Literal["action_required", "cancelled", "failure", "neutral", "success", "skipped",
                        "stale", "timed_out", "startup_failure"] | None
    details_url: str | None = None


class _Event(BaseModel):
    event: Name
    created_at: AwareDatetime
    label: _Label | None = None


def _counted(get: Get, path: str, *, search: bool = False) -> Iterator[dict[str, object]]:
    """Search and check runs wrap their lists. Refuse partial results, including GitHub's search limit."""
    total, seen, page = None, 0, 1
    while total is None or seen < total:
        body, _ = get(f"{path}&per_page={PAGE}&page={page}")
        if search:
            found = _Search.model_validate(body)
            if found.incomplete_results or found.total_count > 1000:
                raise ValueError("incomplete search")
            count, items = found.total_count, found.items
        else:
            checks = _Checks.model_validate(body)
            count, items = checks.total_count, checks.check_runs
        if total is None:
            total = count
        if count != total or len(items) != min(PAGE, total - seen):
            raise ValueError("incomplete page")
        yield from items
        seen += len(items)
        page += 1


def _owner(text: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9-]+", text):
        raise argparse.ArgumentTypeError("invalid GitHub owner")
    return text


def _pulls(get: Get, owner: str, label: str) -> Iterator[tuple[str, int]]:
    if not label.strip() or re.search(r'["\r\n]', label):
        raise ValueError("invalid search")
    query = quote(f'user:{owner} is:pr is:open label:"{label}"', safe="")
    seen: set[tuple[str, int]] = set()
    for item in _counted(get, f"/search/issues?q={query}", search=True):
        hit = _Hit.model_validate(item)
        prefix = f"{GITHUB_API}/repos/"
        repo = hit.repository_url.removeprefix(prefix)
        login, _, name = repo.partition("/")
        if (not hit.repository_url.startswith(prefix) or login.lower() != owner.lower()
                or not re.fullmatch(r"[A-Za-z0-9._-]+", name) or name in (".", "..")
                or hit.number <= 0 or (repo, hit.number) in seen):
            raise ValueError("unexpected search hit")
        seen.add((repo, hit.number))
        yield repo, hit.number


def _checks(get: Get, repo: str, sha: str) -> list[_Check]:
    newest: dict[str, _Check] = {}
    seen: set[int] = set()
    for item in _counted(get, f"/repos/{repo}/commits/{sha}/check-runs?filter=all"):
        check = _Check.model_validate(item)
        if (check.status == "completed") != (check.conclusion is not None):
            raise ValueError("inconsistent check status")
        if check.id in seen:
            raise ValueError("repeated check run")
        seen.add(check.id)
        if check.name not in newest or check.id > newest[check.name].id:
            newest[check.name] = check
    if not newest:
        raise ValueError("no check has reported")
    return [check for check in newest.values() if check.status != "completed" or check.conclusion not in GREEN]


def _command(repo: str, number: int, sha: str, check: _Check) -> str:
    run = re.match(rf"https://github\.com/{re.escape(repo)}/actions/runs/([1-9][0-9]*)(?:[/?#]|$)",
                   check.details_url or "", re.IGNORECASE)
    if not run:
        raise ValueError("failed check names no workflow run")
    target = f"{run[1]} --repo {repo}"
    return (f"gh pr comment {number} --repo {repo} --body 'approve {sha}' && gh run rerun {target} --failed"
            f" && gh run watch {target} --exit-status && gh pr merge {number} --repo {repo} --match-head-commit {sha}")


def _why(body: str) -> str:
    section = re.search(r"^##[ \t]+Why[ \t]*$(.*?)(?=^#{1,2}[ \t]|\Z)", body,
                        re.MULTILINE | re.IGNORECASE | re.DOTALL)
    why = section[1].strip() if section else ""
    if not why:
        text = re.sub(r"^[ \t]*_Requested by.*$", "", body, flags=re.MULTILINE)
        why = re.split(r"\n[ \t]*\n", text.strip(), maxsplit=1)[0]
    return why[:600]


def _since(get: Get, repo: str, number: int, label: str) -> str:
    events = map(_Event.model_validate, pages(get, f"/repos/{repo}/issues/{number}/events"))
    latest: _Event | None = None
    for event in events:
        if event.event in ("labeled", "unlabeled"):
            if not event.label:
                raise ValueError("missing label")
            if event.label.name == label and (latest is None or event.created_at >= latest.created_at):
                latest = event
    if latest is None or latest.event != "labeled":
        raise ValueError("no current label event")
    return latest.created_at.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _grade(get: Get, repo: str, number: int, label: str, reviewer: str) -> str | dict[str, object]:
    pull = _Pull.model_validate(get(f"/repos/{repo}/pulls/{number}")[0])
    if pull.html_url.lower() != f"https://github.com/{repo}/pull/{number}".lower():
        raise ValueError("unexpected pull request URL")
    labels = {one.name for one in pull.labels}
    if pull.state != "open" or label not in labels:
        return "no longer open or labelled"
    if pull.draft:
        return "draft"
    if pull.mergeable is None:
        raise ValueError("mergeability unknown")
    if not pull.mergeable:
        return "conflict"
    sha = pull.head.sha
    failed = _checks(get, repo, sha)
    if any(check.name != "principles" or check.status != "completed" or check.conclusion != "failure"
           for check in failed):
        return "checks"
    if "complexity:low" not in labels and not approved(reviews_of(get, repo, number), sha, reviewer):
        return "missing review"
    body = re.sub(r"<!--.*?(?:-->|\Z)", "", (pull.body or "").replace("\r\n", "\n"), flags=re.DOTALL)
    line = re.search(r"^[ \t]*Merge: Brian red line ([0-9]+)\b", body, re.MULTILINE)
    return {
        "kind": "merge", "item": f"{repo.partition('/')[2]}#{number}", "url": pull.html_url, "title": pull.title,
        "why": _why(body), "red_line": int(line[1]) if line else None, "step": "command" if failed else "button",
        "command": _command(repo, number, sha, failed[0]) if failed else None, "since": _since(get, repo, number, label),
    }


def measure(owner: str, label: str, reviewer: str, bucket: str, check_id: str, publish: bool,
            now: datetime) -> list[Measurement]:
    rows: list[dict[str, object]] = []
    counts: Counter[str] = Counter()
    try:
        token = os.environ["GITHUB_TOKEN"]
        if not token.strip() or not reviewer.strip():
            raise ValueError("missing token or reviewer")

        def get(path: str) -> tuple[object, str]:
            return api_json("GET", path, token)

        for repo, number in _pulls(get, owner, label):
            result = _grade(get, repo, number, label, reviewer)
            if isinstance(result, str):
                counts[result] += 1
            else:
                rows.append(result)
    except Exception as exc:  # noqa: BLE001 - keep the last complete rows
        state, detail = "unknown", f"pull requests could not be read: {failure_location(exc)}"
    else:
        rows.sort(key=lambda row: str(row["since"]))
        store_rows(check_id, rows, bucket=bucket, now=now, publish=publish)
        counts["ready"] = len(rows)
        state, detail = "ok", ", ".join(f"{count} {reason}" for reason, count in sorted(counts.items()))
    return [Measurement(key=owner, state=state, detail=detail, observed_at=now, max_age=MAX_AGE, final_at=now)]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.pull_asks", description=__doc__)
    _ = parser.add_argument("--owner", type=_owner, required=True)
    _ = parser.add_argument("--label", required=True)
    _ = parser.add_argument("--reviewer", required=True)
    add_arguments(parser, check_id="pull-asks")
    args = parser.parse_args(argv)
    owner, label, reviewer = cast(str, args.owner), cast(str, args.label), cast(str, args.reviewer)
    bucket, check_id, publish = cast(str, args.bucket), cast(str, args.check_id), cast(bool, args.publish)
    now = datetime.now(UTC)
    return run_check(
        check_id, lambda: measure(owner, label, reviewer, bucket, check_id, publish, now),
        label="Pull asks", expected=(owner,), bucket=bucket, cadence_minutes=cast(int, args.cadence_minutes),
        grace_minutes=cast(int, args.grace_minutes), publish=publish,
    )


if __name__ == "__main__":
    raise SystemExit(main())
