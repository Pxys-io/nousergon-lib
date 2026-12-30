"""Each test names the failure it prevents. All names are invented."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from nousergon_lib import alert_senders
from nousergon_lib.alert_senders import AlertSendersConfig, measure
from nousergon_lib.costs.capability import StaticIam, build_inventory

NOW = datetime(2030, 5, 2, 6, 0, tzinfo=timezone.utc)
TOPIC = "arn:aws:sns:us-east-1:000000000000:pages"
PUBLISH = {"Effect": "Allow", "Action": "sns:Publish", "Resource": TOPIC}
LOG = {"Effect": "Allow", "Action": "events:Put*", "Resource": "*"}
MAIL = {"Effect": "Allow", "Action": ["ses:SendEmail"], "Resource": "*"}


def account(**roles: list[object]) -> dict[str, object]:
    return {"RoleDetailList": [
        {"RoleName": name, "Path": "/", "RolePolicyList": [{"PolicyName": "own", "PolicyDocument": {"Statement": statements}}]}
        for name, statements in roles.items()
    ]}


def senders(details: dict[str, object], known: dict[str, object] | None = None) -> tuple[str, str, float | None]:
    config = AlertSendersConfig.model_validate({
        "check_id": "alert-senders", "cadence_minutes": 1440, "grace_minutes": 60, "checks_bucket": "example-bucket",
        "topics": ["pages"], "known": known or {},
    })
    found = {item.key: item for item in measure(config, build_inventory(details), NOW)}
    return found["senders"].state, found["senders"].detail, found["both"].value


@pytest.mark.parametrize("sends", [PUBLISH, MAIL, {**PUBLISH, "Resource": "arn:aws:sns:*:*:*"}, {**PUBLISH, "Action": "sns:*"}])
def test_a_role_that_can_alert_but_not_write_the_log_is_named(sends: dict[str, object]) -> None:
    state, detail, _ = senders(account(job=[sends]))
    assert (state, "role:job" in detail) == ("attention", True)


def test_a_role_that_writes_the_log_or_sends_to_no_person_is_no_finding() -> None:
    other = {**PUBLISH, "Resource": "arn:aws:sns:us-east-1:000000000000:machines"}
    assert senders(account(good=[PUBLISH, LOG], quiet=[other], idle=[LOG]))[::2] == ("ok", 1)


def test_a_right_that_a_deny_takes_away_does_not_count_as_writing_the_log() -> None:
    assert senders(account(job=[PUBLISH, LOG, {**LOG, "Effect": "Deny"}]))[0] == "attention"


def test_a_known_sender_stays_quiet_only_until_its_last_day_and_only_while_it_exists() -> None:
    known = {"role:job": {"reaches": "an alarm"}}
    assert senders(account(job=[PUBLISH]), known)[0] == "ok"
    ended = {"role:job": {"reaches": "an alarm", "until": date(2030, 5, 1)}}
    assert "was to end by 2030-05-01" in senders(account(job=[PUBLISH]), ended)[1]
    assert "no longer found" in senders(account(job=[LOG]), known)[1]


def test_a_policy_that_cannot_be_read_is_never_healthy() -> None:
    details = account(job=[LOG])
    details["RoleDetailList"][0]["AttachedManagedPolicies"] = [{"PolicyName": "gone", "PolicyArn": "arn:x"}]  # type: ignore[index]
    assert senders(details)[0] == "unknown"
    assert senders({})[0] == "unknown"


def test_an_account_that_cannot_be_read_ends_in_an_error(tmp_path, capsys) -> None:  # noqa: ANN001
    path = tmp_path / "config.yaml"
    path.write_text("check_id: alert-senders\nchecks_bucket: example-bucket\ncadence_minutes: 1440\ngrace_minutes: 60\n"
                    "topics: [pages]\nknown: {}\n", encoding="utf-8")

    def refused() -> StaticIam:
        raise PermissionError("refused")

    assert alert_senders.main(["--config", str(path)], client=refused) == 1
    assert '"status": "ok"' not in capsys.readouterr().out
