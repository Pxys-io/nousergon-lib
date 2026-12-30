"""Close the open issues that nobody will finish, so that every open issue is one that somebody will.

    python -m nousergon_lib.issue_expiry --config FILE --ledger FILE --bucket BUCKET --cadence-minutes N --grace-minutes N
        [--publish]

An issue has a **home** if it is a track, has an assignee, is in a kept repository, has a kept label,
is named by an open pull request, or its last line ``Waiting for: <what> until <YYYY-MM-DD>`` has not expired.
A milestone holds it through the day after its due day. An undated milestone counts as no milestone.
Queue labels (``queues``) and a home anywhere in the family also count. A track ends a family and gives no
home to its children.

After that extra day a planned issue (without ``ad-hoc``) loses queue and family protection and is due
immediately. Otherwise issues without a home are due together once they have had ``days`` since opening
or reopening. Already labelled ``ad-hoc`` issues are reported instead of closed. Sprint issues and issues by
people outside the organization are never closed. A close adds ``label`` and, unless the ledger already has
one, a reason. ``unexplained`` flags week-end closes that needed a reason.

Publishing also labels unscheduled work ``ad-hoc`` and puts begun or recently completed ad hoc work on the
running sprint. These corrections share the ``most`` limit with closes. ``rows.json`` lists issues without
a home and their closing days, plus ad hoc work still open past ``days`` (``too_old``, no closing day).
Tracks, kept repositories, current waits and ``unlimited_labels`` are exempt from that age report.

It reads with ``GITHUB_TOKEN``. Without ``--publish`` it closes nothing and prints the rows. With it, it writes with the
GitHub App of :func:`nousergon_lib.github_app.installation_token`, one repository and issues only for each token. It
calls no model. It reads the lists and timelines before the first write. Publishers sharing the same config
file use an exclusive flock through publication so they cannot act on the same snapshot.

Standard considered: GitHub's own ``actions/stale``. It runs inside one repository, so every repository would need the
workflow, and it can't see a track, a parent issue or a work queue.
"""

from __future__ import annotations

import argparse
import fcntl
import json
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import cast
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

from nousergon_lib import issue_ledger
from nousergon_lib.config_refusal import config_refusal
from nousergon_lib.github_app import installation_token
from nousergon_lib.github_http import api_json
from nousergon_lib.github_repos import org_repos
from nousergon_lib.issue_ledger import AD_HOC, GitHub, History, Json, Key, Reading, Thing
from nousergon_lib.required_env import required_env
from nousergon_lib.run_check import Measurement, add_arguments, run_check, store_rows
from nousergon_lib.yaml_strict import load_private

EXPECTED = ("expired", "open", "opened", "closed", "without_home", "unexplained", "too_old", "kinds")
DAY = timedelta(days=1)
MAX_AGE = timedelta(hours=1)

Write = Callable[[str, str, str, Mapping[str, object]], object]


class Settings(BaseModel):
    """The private file named by ``--config``. What the ledger's own file says is read from there (``--ledger``)."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    days: int = Field(gt=0)
    unlimited_labels: frozenset[str] = frozenset()
    kept_labels: frozenset[str]
    kept_repositories: frozenset[str] = frozenset()
    #: By repository name: the labels with which a work queue takes an issue.
    queues: Mapping[str, frozenset[str]]
    label: str
    #: The most closes and correction writes in one run. GitHub refuses more than about 500 comments an hour.
    most: int = Field(gt=0)


def root(things: Mapping[Key, Thing], key: Key, tracks: set[Key]) -> Key:
    """The highest issue below a track."""
    seen = {key}
    while (one := things.get(key)) and one.parent and one.parent not in seen and one.parent not in tracks:
        key = one.parent
        seen.add(key)
    return key


def _current(one: Thing, today: date) -> bool:
    return bool(one.due and date.fromisoformat(one.due) >= today - DAY)


def _ended(one: Thing, today: date) -> bool:
    return bool(one.due and not _current(one, today) and AD_HOC not in one.labels)


def _waits(past: History, today: date) -> bool:
    waits = next((found for comment in reversed(past.comments) for line in reversed(comment.body.splitlines())
                  if (found := issue_ledger.WAITS.search(line))), None)
    until = issue_ledger.as_date(waits["until"]) if waits else None
    return bool(until and until >= today)


def _pulled(one: Thing, reading: Reading, past: History) -> bool:
    return any(pull.is_open for pull in reading.naming.get(one.key, {}).values()) or any(pull.is_open for pull in past.pulls)


def homes(reading: Reading, tracks: set[Key], settings: Settings, today: date,
          past: Mapping[Key, History], move: set[Key]) -> list[list[Thing]]:
    """Return the families without a home. After its week an issue stands alone."""
    held: set[Key] = set()
    families: dict[Key, list[Thing]] = {}
    alone: list[list[Thing]] = []
    for one in sorted(reading.things.values(), key=lambda one: (one.created, one.key)):
        if not one.is_open or one.is_pull or one.key in tracks or "sprint" in one.labels:
            continue
        family = root(reading.things, one.key, tracks)
        if (one.assignees or one.repo_name in settings.kept_repositories or one.labels & settings.kept_labels
                or one.key in move or _waits(past[one.key], today) or _pulled(one, reading, past[one.key])):
            held.add(family)
        elif _ended(one, today):
            alone.append([one])
        elif (one.labels & settings.queues.get(one.repo_name, frozenset())
              or _current(one, today)):
            held.add(family)
        elif AD_HOC not in one.labels:
            families.setdefault(family, []).append(one)
    return alone + [family for key, family in families.items() if key not in held]


def _row(one: Thing, due: datetime | None) -> dict[str, object]:
    return {"repo": one.key.repo, "number": one.key.number, "title": one.title, "url": one.url,
            "opened": one.created.isoformat(), "closes_on": due.date().isoformat() if due else None}


def _close(one: Thing, past: History, label: str, write: Write, now: datetime) -> bool:
    ended = _ended(one, now.date())
    age = (now - (past.reopened or one.created)).days
    reason = (f"not finished in {one.milestone}." if ended else
              f"not now. After {age} day{'' if age == 1 else 's'} nobody has this issue.")
    path = f"/repos/{one.key.repo}/issues/{one.key.number}"
    text = (f"Dropped: {reason} To bring it back, reopen it and put it on the next week, assign it, "
            "or add a comment line `Waiting for: <what> until <YYYY-MM-DD>`.")
    reasons = [comment.body for comment in past.comments[past.before_reopened:] if issue_ledger.DROPPED_LINE.search(comment.body)]
    if not reasons:
        _ = write(one.repo_name, "POST", f"{path}/comments", {"body": text})
    if label not in one.labels:
        _ = write(one.repo_name, "POST", f"{path}/labels", {"labels": [label]})
    _ = write(one.repo_name, "PATCH", path, {"state": "closed", "state_reason": "not_planned"})
    # A previous attempt may have posted our comment and failed before closing.
    return ended and not any(body != text for body in reasons)


def _number(plan: Json) -> int:
    value = plan["number"]
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError("invalid milestone number")
    return value


def _sprint(github: GitHub, ledger: issue_ledger.Settings, now: datetime,
            begun: Sequence[Thing]) -> tuple[Json, set[Key], dict[str, int]]:
    """Read the running sprint and its repository-local numbers before the first write."""
    if not ledger.cycle_prefix or not begun:
        return {}, set(), {}

    def milestones(repo: str) -> list[Json]:
        return list(github.pages(f"/repos/{repo}/milestones?state=all&per_page=100"))

    repo = f"{ledger.org}/{ledger.track_repository}"
    plans = milestones(repo)
    starts = {str(plan["title"]): start for plan in plans
              if str(plan["title"]).startswith(ledger.cycle_prefix)
              and (start := issue_ledger.plan_start(str(plan.get("description") or ""))) and start <= now}
    if not starts:
        raise ValueError("no sprint has started")
    title = max(starts, key=starts.__getitem__)
    current = next(plan for plan in plans if plan["title"] == title)
    move = {one.key for one in begun if one.milestone != title and (
        not one.due or (one.is_open and one.milestone in starts and starts[one.milestone] < starts[title]))}
    numbers: dict[str, int] = {}
    for target in sorted({key.repo for key in move}):
        for plan in plans if target == repo else milestones(target):
            if plan["title"] == title:
                numbers[target] = _number(plan)
                break
    return current, move, numbers


def _unchanged(github: GitHub, one: Thing) -> bool:
    latest = github.one(one.key)
    if latest is None or latest.key != one.key or latest.id != one.id:
        raise ValueError("listed issue unavailable or moved")
    # The single-issue response can include extra fields such as closed_by.
    return (latest.updated == one.updated and latest.is_open == one.is_open and latest.completed == one.completed
            and latest.labels == one.labels and latest.assignees == one.assignees
            and latest.milestone == one.milestone and latest.due == one.due)


def _correct(github: GitHub, possible: Sequence[Thing], sprint: Json, move: set[Key], numbers: dict[str, int],
             write: Write, left: int) -> set[Key]:
    corrected: set[Key] = set()
    for one in possible:
        label = AD_HOC not in one.labels
        if not left or not (label or one.key in move):
            continue
        if not _unchanged(github, one):
            continue
        path = f"/repos/{one.key.repo}/issues/{one.key.number}"
        if label:
            _ = write(one.repo_name, "POST", f"{path}/labels", {"labels": [AD_HOC]})
            left -= 1
            corrected.add(one.key)
        if one.key not in move or not left:
            continue
        if one.key.repo not in numbers:
            body = {key: sprint[key] for key in ("title", "description", "due_on")}
            made = write(one.repo_name, "POST", f"/repos/{one.key.repo}/milestones", body)
            numbers[one.key.repo] = _number(cast("Json", made))
            left -= 1
        if left:
            _ = write(one.repo_name, "PATCH", path, {"milestone": numbers[one.key.repo]})
            left -= 1
            corrected.add(one.key)
    return corrected


def expire(github: GitHub, families: Sequence[Sequence[Thing]], past: Mapping[Key, History],
           opened: Mapping[Key, datetime], settings: Settings, write: Write | None, now: datetime,
           run_id: str) -> tuple[dict[Key, dict[str, object]], set[Key], list[str], bool]:
    rows: dict[Key, dict[str, object]] = {}
    closed: set[Key] = set()
    unexplained: list[str] = []
    stopped = False
    for family in families:
        due = {one.key: now if _ended(one, now.date()) else opened[one.key] + DAY * settings.days
               for one in family if one.ours}
        ready = max(due.values(), default=now) <= now
        for one in family:
            if write is None or not ready or not one.ours or len(closed) >= settings.most:
                stopped = stopped or (write is not None and ready and one.ours)
                rows[one.key] = _row(one, due.get(one.key))
                continue
            if not _unchanged(github, one):
                continue
            if _close(one, past[one.key], settings.label, write, now):
                unexplained.append(str(one.key))
            closed.add(one.key)
            print(json.dumps({"component": "issue-expiry", "step": "close", "run_id": run_id, "issue": str(one.key)}), flush=True)
    return rows, closed, unexplained, stopped


def app_write(repo: str, method: str, path: str, body: Mapping[str, object]) -> object:
    """Write to one repository's issues as the GitHub App. ``repo`` has no owner."""
    token = installation_token(permissions={"issues": "write"}, repositories=[repo])
    return api_json(method, path, token, dict(body))[0]


def measure(settings: Settings, ledger: issue_ledger.Settings, check_id: str, bucket: str, publish: bool, now: datetime,
            write: Write = app_write) -> list[Measurement]:
    token, run_id = required_env("GITHUB_TOKEN"), uuid4().hex
    repos = [cast("str", repo["full_name"]) for repo in org_repos(ledger.org, token)
             if not repo.get("archived") and cast("str", repo["name"]) not in ledger.left_out]
    github = GitHub(token)
    since, recent = now - DAY, now - 2 * DAY
    with ThreadPoolExecutor(issue_ledger.READERS) as pool:
        reading = issue_ledger.read_lists(github, repos, recent, ledger, pool)
        issues = [one for one in reading.things.values() if not one.is_pull]
        tracks = {one.key for one in issues if issue_ledger.is_track(one, ledger)}
        if not any(one.is_open and one.key in tracks for one in issues):
            raise ValueError("no open issue is a track")

        def read(one: Thing) -> tuple[Key, History]:
            return one.key, issue_ledger.history(github.pages(
                f"/repos/{one.key.repo}/issues/{one.key.number}/timeline?per_page=100"), ledger)

        past = dict(pool.map(read, [one for one in issues if one.is_open and one.key not in tracks
                                    and one.repo_name not in settings.kept_repositories]))

    def candidate(one: Thing) -> bool:
        if not one.ours or one.key in tracks or "sprint" in one.labels or one.repo_name in settings.kept_repositories:
            return False
        if one.is_open:
            return not one.due or AD_HOC in one.labels
        return bool(AD_HOC in one.labels and not one.due and one.completed and one.closed and one.closed >= recent)

    possible = [one for one in issues if candidate(one)] if publish else []
    begun = [one for one in possible if not one.is_open or one.assignees or one.labels.intersection(ledger.start_labels)
             or _pulled(one, reading, past[one.key])]
    sprint, move, numbers = _sprint(github, ledger, now, begun)
    opened = {key: history.reopened or reading.things[key].created for key, history in past.items()}
    families = homes(reading, tracks, settings, now.date(), past, move)
    rows, closed, unexplained, stopped = expire(github, families, past, opened, settings, write if publish else None, now, run_id)
    expired = len(closed)
    remaining = [one for one in possible if one.key not in closed]
    corrected = _correct(github, remaining, sprint, move, numbers, write, settings.most - expired)
    for key in corrected:
        _ = rows.pop(key, None)
    old = sorted((opened[one.key], one.key) for one in issues
                 if one.key in past and (AD_HOC in one.labels or one.key in corrected)
                 and not one.labels & settings.unlimited_labels and not _waits(past[one.key], now.date())
                 and opened[one.key] < now - settings.days * DAY)
    oldest = ", ".join(f"{key} ({(now - start).days} days)" for start, key in old[:5])
    counts = {"open": sum(one.is_open for one in issues) - expired,
              "opened": sum(one.created >= since for one in issues),
              "closed": sum(one.closed is not None and one.closed >= since for one in issues) + expired,
              "without_home": len(rows), "kinds": len(corrected)}
    print(json.dumps({"component": check_id, "step": "pass", "run_id": run_id, "repositories": len(repos),
                      "reads": github.reads, "expired": expired, **counts}), flush=True)
    for _, key in old:
        rows[key] = _row(reading.things[key], None)
    store_rows(check_id, list(rows.values()), bucket=bucket, now=now, publish=publish)
    observed = datetime.now(timezone.utc)
    return [
        Measurement(key="expired", state="attention" if stopped else "ok", value=expired,
                    detail=f"{expired} closed" + (", and more are due: it stopped at the limit" if stopped else ""),
                    observed_at=observed, max_age=MAX_AGE, final_at=now),
        Measurement(key="unexplained", state="attention" if unexplained else "ok", value=len(unexplained),
                    detail=", ".join(unexplained[:5]) or "0", observed_at=observed, max_age=MAX_AGE, final_at=now),
        Measurement(key="too_old", state="attention" if old else "ok", value=len(old),
                    detail=f"{oldest}. Finish it, put it on the next week, or close it with Dropped: <why>." if old else "0",
                    observed_at=observed, max_age=MAX_AGE, final_at=now),
        *(Measurement(key=key, state="ok", detail=str(value), value=value, observed_at=observed, max_age=MAX_AGE, final_at=now)
          for key, value in counts.items())]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.issue_expiry", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    add_arguments(parser, check_id="issue-expiry")
    _ = parser.add_argument("--config", type=Path, required=True, help="the settings: see class Settings")
    _ = parser.add_argument("--ledger", type=Path, required=True, help="the settings of nousergon_lib.issue_ledger")
    args = parser.parse_args(argv)
    with ExitStack() as stack:
        try:
            if args.publish:
                handle = stack.enter_context(cast("Path", args.config).open("rb"))
                fcntl.flock(handle, fcntl.LOCK_EX)
            settings = Settings.model_validate(load_private(cast("Path", args.config)))
            ledger = issue_ledger.Settings.model_validate(load_private(cast("Path", args.ledger)))
        except Exception as exc:  # noqa: BLE001 - the message can quote a value of a private file
            parser.error(f"the settings are not valid: {config_refusal(exc, Settings, issue_ledger.Settings)}")
        check_id, bucket, publish = cast("str", args.check_id), cast("str", args.bucket), cast("bool", args.publish)
        now = datetime.now(timezone.utc)
        return run_check(check_id, lambda: measure(settings, ledger, check_id, bucket, publish, now), label="Issues without a home",
                         expected=EXPECTED, bucket=bucket, cadence_minutes=cast("int", args.cadence_minutes),
                         grace_minutes=cast("int", args.grace_minutes), publish=publish)


if __name__ == "__main__":
    raise SystemExit(main())
