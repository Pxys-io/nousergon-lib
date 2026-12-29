"""The open pull requests that wait for a review, and for how long.

    python -m nousergon_lib.review_wait --org ORG --reviewer LOGIN --asked-by LABEL --hours N --bucket BUCKET
        --cadence-minutes N --grace-minutes N [--leave-out OWNER/NAME ...] [--publish]

:mod:`nousergon_lib.review_request` says which pull request asks for a review, since when, and what counts as an answer.

The measurement ``oldest_hours`` is ``attention`` once one has waited longer than ``--hours``: the program that reviews
has stopped, or can't keep up. Each run writes ``rows.json`` next to the verdict, one row for each waiting change,
longest wait first.

It reads with ``GITHUB_TOKEN``, keeps no record of its own and calls no model. A run that can't read everything fails.

Standard considered: GitHub's scheduled reminders. They post a list to a chat for each team or person, not to a monitor,
and they do not know which change needs a review.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import NamedTuple, cast

from nousergon_lib.github_http import api_json
from nousergon_lib.github_repos import list_org_repos_archived_flags
from nousergon_lib.required_env import required_env
from nousergon_lib.review_request import Get, pages, review_request
from nousergon_lib.run_check import Measurement, add_arguments, run_check, store_rows

EXPECTED = ("oldest_hours", "waiting")
MAX_AGE = timedelta(hours=1)
#: GitHub asks for few requests at a time.
READERS = 4

Json = Mapping[str, object]


class Wait(NamedTuple):
    since: datetime
    repo: str
    number: int
    title: str
    url: str


def waiting(get: Get, repos: Sequence[str], reviewer: str, asked_by: str) -> list[Wait]:
    def pulls(repo: str) -> list[tuple[str, Json]]:
        return [(repo, pull) for pull in pages(get, f"/repos/{repo}/pulls?state=open")
                if any(label["name"] == asked_by for label in cast("list[Json]", pull["labels"]))]

    def one(found: tuple[str, Json]) -> Wait | None:
        repo, pull = found
        number = cast("int", pull["number"])
        request = review_request(get, repo, number, asked_by, reviewer)
        if request is None or request.verdict:
            return None
        return Wait(request.asked, repo, number, cast("str", pull["title"]), cast("str", pull["html_url"]))

    with ThreadPoolExecutor(READERS) as pool:
        found = [pull for some in pool.map(pulls, repos) for pull in some]
        return sorted(wait for wait in pool.map(one, found) if wait)


def measure(get: Get, repos: Sequence[str], reviewer: str, asked_by: str, hours: int,
            check_id: str, bucket: str, publish: bool, now: datetime) -> list[Measurement]:
    waits = waiting(get, repos, reviewer, asked_by)
    aged = [(wait, (now - wait.since).total_seconds() / 3600) for wait in waits]
    store_rows(check_id, [{"repo": wait.repo, "number": wait.number, "title": wait.title, "url": wait.url,
                           "since": wait.since.isoformat(), "hours": round(age, 1)} for wait, age in aged],
               bucket=bucket, now=now, publish=publish)
    late = [f"{wait.repo.partition('/')[2]}#{wait.number}" for wait, age in aged if age > hours]
    oldest = max(round(aged[0][1], 1), 0.0) if aged else 0.0
    detail = f"{len(late)} waited more than {hours} hours for a review: {', '.join(late[:10])}" if late else f"longest wait {oldest} hours"
    ended = datetime.now(timezone.utc)
    return [Measurement(key="oldest_hours", state="attention" if late else "ok", detail=detail, value=oldest,
                        observed_at=ended, max_age=MAX_AGE, final_at=now),
            Measurement(key="waiting", state="ok", detail=str(len(waits)), value=len(waits),
                        observed_at=ended, max_age=MAX_AGE, final_at=now)]


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.review_wait", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    add_arguments(parser, check_id="review-wait")
    _ = parser.add_argument("--org", required=True)
    _ = parser.add_argument("--reviewer", required=True, help="login of the App whose vote is the review")
    _ = parser.add_argument("--hours", type=int, required=True, help="the longest wait that is fine")
    _ = parser.add_argument("--leave-out", nargs="*", default=[], metavar="OWNER/NAME", help="repositories that are not read")
    _ = parser.add_argument("--asked-by", metavar="LABEL", required=True, help="the label that asks for a review")
    args = parser.parse_args(argv)
    now, check_id, bucket, publish = datetime.now(timezone.utc), cast("str", args.check_id), cast("str", args.bucket), cast("bool", args.publish)

    def work() -> list[Measurement]:
        token = required_env("GITHUB_TOKEN")
        repos = [name for name, archived in list_org_repos_archived_flags(cast("str", args.org), token).items()
                 if not archived and name not in cast("list[str]", args.leave_out)]
        return measure(lambda path: api_json("GET", path, token), repos, cast("str", args.reviewer),
                       cast("str", args.asked_by), cast("int", args.hours), check_id, bucket, publish, now)

    return run_check(check_id, work, label="Changes waiting for a review", expected=EXPECTED, bucket=bucket,
                     cadence_minutes=cast("int", args.cadence_minutes), grace_minutes=cast("int", args.grace_minutes), publish=publish)


if __name__ == "__main__":
    raise SystemExit(main())
