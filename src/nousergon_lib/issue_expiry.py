"""Close the open issues that nobody will finish, so that every open issue is one that somebody will.

    python -m nousergon_lib.issue_expiry --config FILE --ledger FILE --bucket BUCKET --cadence-minutes N --grace-minutes N
        [--publish]

An issue has a **home** if it is a track, has an assignee, is in a kept repository, has a kept label or a queue
label for its repository, is named by an open pull request, or has a date that still holds. A comment line
``Waiting for: <what> until <YYYY-MM-DD>`` holds through that day. A milestone holds through the day after its due
day (UTC), giving people Monday to decide what to do with work due Sunday. A milestone without a day gives no home.

Parents and sub-issues share homes within a family, stopping at a track. Once a week ends, a planned issue (one
without ``ad-hoc``) stands alone, loses its queue home and is due immediately. Otherwise a family without a home
is due when its youngest issue has been open for ``days``, counting from the last reopening. We close as not planned
with ``label``, keeping a member's or app's ``Dropped: <why>`` or explaining how to bring the issue back.
``unexplained`` calls out closes after a week for which we had to supply the reason.

After closures we label open issues without a milestone ``ad-hoc``. With the ledger's ``cycle_prefix``, we put begun
ad hoc work and work completed in the last two days without a milestone on the latest sprint whose ``starts:`` has
passed. An assignee, a ledger start label or an open pull request naming the issue means work has begun.
These corrections (``kinds``) skip tracks, sprint issues and kept repositories. We never change issues by
people outside the organization. A bot is an App that the organization installed.

``rows.json`` lists issues without a home and when they are due. It also lists ``too_old`` ad hoc issues open longer
than ``days``, reported instead of closed, with no closing date. Tracks, kept repositories, ``unlimited_labels`` and
unexpired waits are exempt from that report. ``expired`` flags runs stopped at ``most`` closures and corrections.

It reads with ``GITHUB_TOKEN``. Without ``--publish`` it writes nothing and prints the rows. With it, it writes with the
GitHub App of :func:`nousergon_lib.github_app.installation_token`, one repository and issues only for each token. It
calls no model. A run that can't read everything fails before it closes anything.

Standard considered: GitHub's own ``actions/stale``. It runs inside one repository, so every repository would need the
workflow, and it can't see a track, a parent issue or a work queue.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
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
from nousergon_lib.issue_ledger import GitHub, Key, Thing
from nousergon_lib.required_env import required_env
from nousergon_lib.run_check import Measurement, add_arguments, run_check, store_rows
from nousergon_lib.yaml_strict import load_private

EXPECTED = ("expired", "open", "opened", "closed", "without_home", "unexplained", "too_old", "kinds")
AD_HOC = "ad-hoc"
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
    #: The most issues closed or corrected in one run. GitHub refuses more than about 500 comments an hour.
    most: int = Field(gt=0)


def root(things: Mapping[Key, Thing], key: Key, separate: set[Key]) -> Key:
    """The highest issue of the family that GitHub's lists hold."""
    if key in separate:
        return key
    seen = {key}
    while (one := things.get(key)) and one.parent and one.parent not in seen and one.parent not in separate:
        key = one.parent
        seen.add(key)
    return key


def _current(due: str | None, today: date) -> bool:
    """A malformed GitHub day must not turn a plan into an orphan."""
    return bool(due and date.fromisoformat(due[:10]) >= today - DAY)


def homes(issues: Sequence[Thing], families: Mapping[Key, Key], tracks: set[Key], ended: set[Key],
          pulled: set[Key], dated: set[Key], settings: Settings) -> set[Key]:
    def held(one: Thing) -> bool:
        return bool(
            one.key in tracks or one.assignees or one.repo_name in settings.kept_repositories
            or one.labels & settings.kept_labels or one.key in pulled or one.key in dated
            or (one.key not in ended and one.labels & settings.queues.get(one.repo_name, frozenset())))

    held_families = {families[one.key] for one in issues if held(one)}
    return {one.key for one in issues if families[one.key] in held_families}


def _sprints(github: GitHub, ledger: issue_ledger.Settings, now: datetime, candidates: Sequence[Thing]
             ) -> tuple[issue_ledger.Json, dict[str, int], set[Key], set[str]]:
    """Read the running plan and local milestone numbers before any write."""
    def plans(repo: str) -> list[issue_ledger.Json]:
        return list(github.pages(f"/repos/{repo}/milestones?state=all&per_page=100"))

    repo = f"{ledger.org}/{ledger.track_repository}"
    source = plans(repo)
    started = {cast("str", plan["title"]): start for plan in source
               if cast("str", plan["title"]).startswith(ledger.cycle_prefix or "")
               and (start := issue_ledger.plan_start(cast("str", plan.get("description") or ""))) and start <= now}
    if not started:
        raise ValueError("no sprint has started")
    title = max(started, key=started.__getitem__)
    current = next(plan for plan in source if plan["title"] == title)
    earlier = {name for name, at in started.items() if at < started[title]}
    assign = {one.key for one in candidates if not one.milestone or one.milestone in earlier}
    numbers: dict[str, int] = {}
    holds: set[str] = set()
    for target in {key.repo for key in assign}:
        local = current
        for plan in source if target == repo else plans(target):
            if plan["title"] == title:
                local = plan
                numbers[target] = _number(plan)
                break
        if _current(cast("str | None", local["due_on"]), now.date()):
            holds.add(target)
    return current, numbers, assign, holds


def _number(plan: issue_ledger.Json) -> int:
    number = plan["number"]
    if not isinstance(number, int) or isinstance(number, bool) or number <= 0:
        raise ValueError("invalid milestone number")
    return number


def _row(one: Thing, due: datetime | None) -> dict[str, object]:
    return {"repo": one.key.repo, "number": one.key.number, "title": one.title, "url": one.url,
            "opened": one.created.isoformat(), "closes_on": due.date().isoformat() if due else None}


def _waiting(past: issue_ledger.History, today: date) -> bool:
    waits = next((found for comment in reversed(past.comments) for line in reversed(comment.body.splitlines())
                  if (found := issue_ledger.WAITS.search(line))), None)
    until = issue_ledger.as_date(waits["until"]) if waits else None
    return bool(until and until >= today)


def _close(one: Thing, past: issue_ledger.History, label: str, write: Write, now: datetime, ended: bool) -> bool:
    """Whether we supplied the reason."""
    age = (now - (past.reopened or one.created)).days
    reason = (f"not finished in {one.milestone}." if ended else
              f"not now. After {age} day{'' if age == 1 else 's'} nobody has this issue.")
    text = (f"Dropped: {reason} To bring it back, reopen it and put it on the next week, assign it, "
            "or add a comment line `Waiting for: <what> until <YYYY-MM-DD>`.")
    path = f"/repos/{one.key.repo}/issues/{one.key.number}"
    reasons = [comment.body for comment in past.comments[past.before_reopened:] if issue_ledger.DROPPED_LINE.search(comment.body)]
    if not reasons:
        _ = write(one.repo_name, "POST", f"{path}/comments", {"body": text})
    _ = write(one.repo_name, "POST", f"{path}/labels", {"labels": [label]})
    _ = write(one.repo_name, "PATCH", path, {"state": "closed", "state_reason": "not_planned"})
    # A previous attempt may have posted our reason and failed before closing.
    return all(body == text for body in reasons)


def _correct(one: Thing, label: bool, sprint: issue_ledger.Json | None, numbers: dict[str, int], write: Write) -> None:
    repo = one.key.repo
    path = f"/repos/{repo}/issues/{one.key.number}"
    if label:
        _ = write(one.repo_name, "POST", f"{path}/labels", {"labels": [AD_HOC]})
    if sprint:
        if repo not in numbers:
            body = {key: sprint[key] for key in ("title", "description", "due_on")}
            made = cast("issue_ledger.Json", write(one.repo_name, "POST", f"/repos/{repo}/milestones", body))
            numbers[repo] = _number(made)
        _ = write(one.repo_name, "PATCH", path, {"milestone": numbers[repo]})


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
    since = now - 2 * DAY
    age_limit = DAY * settings.days
    today = now.date()

    def read(one: Thing) -> tuple[Key, issue_ledger.History]:
        return one.key, issue_ledger.history(github.pages(
            f"/repos/{one.key.repo}/issues/{one.key.number}/timeline?per_page=100"), ledger)

    with ThreadPoolExecutor(issue_ledger.READERS) as pool:
        reading = issue_ledger.read_lists(github, repos, since, ledger, pool)
        issues = [one for one in reading.things.values() if not one.is_pull]
        opened = sorted((one for one in issues if one.is_open), key=lambda one: (one.created, one.key))
        tracks = {one.key for one in issues if issue_ledger.is_track(one, ledger)}
        if not any(one.key in tracks for one in opened):
            raise ValueError("no open issue is a track")
        dated = {one.key for one in opened if _current(one.due, today)}
        ended = {one.key for one in opened if one.due and one.key not in dated and AD_HOC not in one.labels}
        separate = tracks | ended
        families = {one.key: root(reading.things, one.key, separate) for one in opened}
        pulled = {key for key, pulls in reading.naming.items() if any(pull.is_open for pull in pulls.values())}
        safe = homes(opened, families, tracks, ended, pulled, dated, settings)
        eligible = [one for one in issues if one.ours and one.key not in tracks and "sprint" not in one.labels
                    and one.repo_name not in settings.kept_repositories]
        label = {one.key for one in eligible if one.is_open and not one.milestone and AD_HOC not in one.labels}
        adhoc = {one.key for one in opened if AD_HOC in one.labels}
        possible = adhoc | label if publish else adhoc

        # Even a queued issue can have a recent reopening, a wait or a pull visible only in the timeline.
        def needs_history(one: Thing) -> bool:
            if one.key not in safe:
                return True
            if one.key not in possible or one.key in tracks or one.repo_name in settings.kept_repositories:
                return False
            return now - one.created > age_limit or bool(publish and ledger.cycle_prefix and one.key not in pulled)

        past = dict(pool.map(read, filter(needs_history, opened)))
    pulled.update(key for key, history in past.items() if any(pull.is_open for pull in history.pulls))
    waiting = {key for key, history in past.items() if _waiting(history, today)}
    held = {families[key] for key in past if key in pulled or key in waiting}
    safe.update(key for key, family in families.items() if family in held)

    def needs_sprint(one: Thing) -> bool:
        if one.is_open:
            return bool(one.key in pulled or one.assignees or one.labels.intersection(ledger.start_labels))
        if one.milestone or one.not_planned or not one.closed or one.closed < since:
            return False
        # Thing.not_planned is also false for a close without a reason. Only GitHub's explicit completion counts.
        payload, _ = github.get(f"/repos/{one.key.repo}/issues/{one.key.number}")
        return cast("issue_ledger.Json", payload)["state_reason"] == "completed"

    assign: set[Key] = set()
    numbers: dict[str, int] = {}
    sprint = None
    holds: set[str] = set()
    if publish and ledger.cycle_prefix:
        candidates = [one for one in eligible if (AD_HOC in one.labels or one.key in label) and needs_sprint(one)]
        if candidates:
            sprint, numbers, assign, holds = _sprints(github, ledger, now, candidates)

    started = {one.key: past[one.key].reopened or one.created for one in opened if one.key in past}
    homeless = [one for one in opened if one.key not in safe]
    deadlines = {one.key: (now if one.key in ended else started[one.key] + age_limit)
                 for one in homeless if one.ours}
    young = {families[key] for key, at in deadlines.items() if at > now or key in assign}
    closed: set[Key] = set()
    corrected: set[Key] = set()
    unexplained: list[str] = []
    stopped = False
    if publish:
        # Close due issues first. A correction must not reset the freshness check or consume a due issue's turn.
        closing = [one for one in homeless if one.key in deadlines and one.key not in adhoc
                   and families[one.key] not in young]
        closing_keys = {one.key for one in closing}
        changes = (label | assign) - closing_keys
        corrections = [one for one in eligible if one.key in changes]
        for one in closing + corrections:
            if len(closed) + len(corrected) >= settings.most:
                stopped = True
                break
            latest = github.one(one.key)
            if (latest is None or latest.key != one.key or latest.id != one.id or latest.updated != one.updated
                    or latest.is_open != one.is_open or latest.labels != one.labels or latest.assignees != one.assignees
                    or latest.milestone != one.milestone or latest.due != one.due or latest.parent != one.parent):
                continue  # someone touched it since the lists were read: the next run looks again
            if one.key in closing_keys:
                if _close(one, past[one.key], settings.label, write, now, one.key in ended) and one.key in ended:
                    unexplained.append(str(one.key))
                closed.add(one.key)
                print(json.dumps({"component": check_id, "step": "close", "run_id": run_id, "issue": str(one.key)}), flush=True)
            else:
                _correct(one, one.key in label, sprint if one.key in assign else None, numbers, write)
                corrected.add(one.key)

    adhoc.update(corrected & label)
    if holds:
        placed = {families[key] for key in corrected & assign if key in families and key.repo in holds}
        safe.update(key for key, family in families.items() if family in placed)
    old = sorted((one for one in opened if one.key in started and one.key not in waiting
                  and one.key in adhoc and not one.labels & settings.unlimited_labels
                  and now - started[one.key] > age_limit), key=lambda one: started[one.key])
    ages = [f"{one.key} ({(now - started[one.key]).days} days)" for one in old[:issue_ledger.NAMED]]
    remaining = [one for one in homeless if one.key not in closed and one.key not in safe]
    rows = [_row(one, None if one.key in adhoc else deadlines.get(one.key)) for one in remaining]
    rows.extend(_row(one, None) for one in old if one.key in safe)
    expired = len(closed)
    counts = {"open": len(opened) - expired, "kinds": len(corrected),
              "opened": sum(one.created >= now - DAY for one in issues),
              "closed": sum(one.closed is not None and one.closed >= now - DAY for one in issues) + expired,
              "without_home": len(remaining)}
    print(json.dumps({"component": check_id, "step": "pass", "run_id": run_id, "repositories": len(repos),
                      "reads": github.reads, "expired": expired, **counts}), flush=True)
    store_rows(check_id, rows, bucket=bucket, now=now, publish=publish)
    observed = datetime.now(timezone.utc)
    return [
        Measurement(key="expired", state="attention" if stopped else "ok", value=expired,
                    detail=f"{expired} closed" + (", and more are due: it stopped at the limit" if stopped else ""),
                    observed_at=observed, max_age=MAX_AGE, final_at=now),
        Measurement(key="unexplained", state="attention" if unexplained else "ok", value=len(unexplained),
                    detail=", ".join(unexplained[:issue_ledger.NAMED]) or "0", observed_at=observed, max_age=MAX_AGE, final_at=now),
        Measurement(key="too_old", state="attention" if old else "ok", value=len(old),
                    detail=(", ".join(ages) + ". Finish it, put it on the next week, or close it with Dropped: <why>."
                            if old else "0"), observed_at=observed, max_age=MAX_AGE, final_at=now),
        *(Measurement(key=key, state="ok", detail=str(value), value=value, observed_at=observed, max_age=MAX_AGE, final_at=now)
          for key, value in counts.items())]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.issue_expiry", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    add_arguments(parser, check_id="issue-expiry")
    _ = parser.add_argument("--config", type=Path, required=True, help="the settings: see class Settings")
    _ = parser.add_argument("--ledger", type=Path, required=True, help="the settings of nousergon_lib.issue_ledger")
    args = parser.parse_args(argv)
    try:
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
