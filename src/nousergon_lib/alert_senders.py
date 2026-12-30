"""Find who can alert a person without the alert sorter hearing of it.

Run with ``python -m nousergon_lib.alert_senders --config FILE [--publish]``.

A role, user or group that may publish to an alert topic or send mail, but may not write to the alert log
(``events:PutEvents``), alerts around the sorter: its message reaches a person and no record. The config declares each
known one with how the sorter hears of it instead (an alarm, a check result) and, when that ends, a last day. A sender
that is not declared is a finding. So is a declared one past its last day, and one that is no longer found.

The rights are read once with ``iam:GetAccountAuthorizationDetails`` and resolved by :mod:`nousergon_lib.costs.capability`.
A policy that can't be read makes the result ``unknown``, never ``ok``.

It doesn't see what sends without a role: an alarm, an event rule or a budget that names a topic itself.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Annotated, Literal, cast

from pydantic import BaseModel, ConfigDict, Field

from nousergon_lib.check_settings import CheckSettings
from nousergon_lib.config_refusal import config_refusal
from nousergon_lib.cost_gate.grade import globs_overlap
from nousergon_lib.costs.capability import (
    IamClient,
    Principal,
    Statement,
    build_inventory,
    fetch_account_authorization_details,
    iam_client,
    statement_covers,
)
from nousergon_lib.run_check import Measurement, run_check
from nousergon_lib.yaml_strict import safe_load_unique

EXPECTED = ("senders", "both")
LOG_ACTION = "events:PutEvents"
MAIL_ACTIONS = ("ses:SendEmail", "ses:SendRawEmail")

Text = Annotated[str, Field(min_length=1)]


class Known(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    #: How the sorter hears of what this one sends.
    reaches: Text
    #: The last day it may still be found.
    until: Annotated[date, Field(strict=False)] | None = None


class AlertSendersConfig(CheckSettings):
    checks_bucket: Text
    #: Names of the topics whose messages reach a person.
    topics: Annotated[list[Text], Field(min_length=1)]
    #: ``role:NAME``, ``user:NAME`` or ``group:NAME`` to what is known of it.
    known: dict[str, Known]


def _on_topic(statement: Statement, topics: Sequence[str]) -> bool:
    if "NotResource" in statement:
        return True
    resources = statement.get("Resource")
    names = cast("list[object]", resources if isinstance(resources, list) else [resources])
    return any(globs_overlap(str(name), f"arn:aws*:sns:*:*:{topic}") for name in names for topic in topics)


def can_alert(principal: Principal, topics: Sequence[str]) -> bool:
    """It may publish to one of ``topics`` or send mail."""
    allows = principal.statements()
    publish = not principal.standing_denies("sns:Publish") and any(
        statement_covers(st, "sns:Publish") and _on_topic(st, topics) for st in allows)
    return publish or any(
        not principal.standing_denies(action) and any(statement_covers(st, action) for st in allows)
        for action in MAIL_ACTIONS)


def can_log(principal: Principal) -> bool:
    return not principal.standing_denies(LOG_ACTION) and any(
        statement_covers(st, LOG_ACTION) for st in principal.statements())


def measure(config: AlertSendersConfig, inventory: Mapping[str, Principal], now: datetime) -> list[Measurement]:
    """``senders``: those the sorter doesn't hear of. ``both``: how many write to the log and may still send as well."""
    def item(key: str, state: Literal["ok", "attention", "unknown"], detail: str, value: float | None) -> Measurement:
        return Measurement(key=key, state=state, detail=detail, value=value, observed_at=now, final_at=now,
                           max_age=timedelta(hours=1))

    unread = sorted(who for who, principal in inventory.items() if principal.unresolved)
    if unread or not inventory:
        detail = f"policies that can't be read: {', '.join(unread) or 'no principal was returned'}"
        return [item(key, "unknown", detail, None) for key in EXPECTED]
    senders = {who for who, principal in inventory.items() if can_alert(principal, config.topics)}
    around = {who for who in senders if not can_log(inventory[who])}
    ended = {who for who, known in config.known.items() if known.until and known.until < now.date()}
    problems = [
        *(f"{who} can alert a person and not write to the alert log" for who in sorted(around - set(config.known))),
        *(f"{who} was to end by {config.known[who].until}" for who in sorted(around & ended)),
        *(f"{who} is declared and no longer found: take it off the list" for who in sorted(set(config.known) - around)),
    ]
    count = f"{len(around)} known sender(s) reach the sorter another way"
    return [
        item("senders", "attention" if problems else "ok", "; ".join(problems) or count, len(around)),
        item("both", "ok", f"{len(senders - around)} write to the alert log and may still send by themselves",
             len(senders - around)),
    ]


def main(argv: Sequence[str] | None = None, *, client: Callable[[], IamClient] = iam_client) -> int:
    parser = argparse.ArgumentParser(prog="python -m nousergon_lib.alert_senders")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--publish", action="store_true")
    args = parser.parse_args(argv)
    try:
        config = AlertSendersConfig.model_validate(safe_load_unique(args.config.read_text(encoding="utf-8")))
    except Exception as exc:  # noqa: BLE001 - parser messages can expose config values
        print(json.dumps({"step": "config", "error": config_refusal(exc, AlertSendersConfig, Known)}), flush=True)
        return 1
    now = datetime.now(timezone.utc)
    return run_check(
        config.check_id,
        lambda: measure(config, build_inventory(fetch_account_authorization_details(client())), now),
        label="Senders around the alert sorter", expected=EXPECTED, bucket=config.checks_bucket,
        cadence_minutes=config.cadence_minutes, grace_minutes=config.grace_minutes, publish=args.publish,
    )


if __name__ == "__main__":
    sys.exit(main())
