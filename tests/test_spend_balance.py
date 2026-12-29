"""Prepaid balances in the spend monitor. Each test names the production failure it catches. All names and figures
are invented."""

from __future__ import annotations

import gzip
import json
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import boto3
import pytest
import requests
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from moto import mock_aws
from pydantic import ValidationError

from nousergon_lib.fleet_check_result import ALLOW_TEST_WRITES_ENV, build, emit
from nousergon_lib.run_check import ATTENTION_EXIT, Measurement, derive
from nousergon_lib.spend import monitor
from nousergon_lib.spend.balance import burn_per_day, state_deepinfra, state_recorded
from nousergon_lib.spend.meters import DEEPINFRA_CHECKLIST_URL
from nousergon_lib.spend.models import (
    BalanceReading,
    BalanceRow,
    DeepInfraBalanceSource,
    RecordedBalanceSource,
    SpendConfig,
    SpendError,
)
from nousergon_lib.spend.store import DocumentStore
from nousergon_lib.yaml_strict import safe_load_unique

NOW = datetime(2031, 12, 14, 15, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)
CREDIT: dict[str, object] = {
    "meter": "deepinfra_balance",
    "line": "models-credit",
    "label": "Models credit",
    "secret": "/example/models",
    "warn_days": 3,
    "floor_usd": 5.0,
    "burn_days": 7.0,
    "min_burn_hours": 6.0,
    "max_unread_hours": 3.0,
}
RECORDED: dict[str, object] = {
    "meter": "recorded_balance",
    "line": "chat-credit",
    "label": "Chat credit",
    "warn_days": 3,
    "floor_usd": 2.0,
    "balance_usd": 40.0,
    "recorded_at": "2031-12-12T15:00:00Z",
    "burn_usd_per_day": 4.0,
    "max_record_days": 10.0,
}
LINE: dict[str, object] = {
    "meter": "deepinfra",
    "line": "models",
    "label": "Models",
    "secret": "/example/models",
    "budget_usd": 20.0,
    "alert_at_percent": [80.0],
    "max_unread_hours": 3.0,
}


def config(**balances: dict[str, object]) -> SpendConfig:
    return SpendConfig.model_validate(
        {
            "check_id": "example-spend",
            "checks_bucket": "example-bucket",
            "cadence_minutes": 60,
            "grace_minutes": 30,
            "document": "s3://example-bucket/spend/",
            "sources": [LINE],
            "balances": list(balances.values()),
        }
    )


class World:
    def __init__(self) -> None:
        self.s3 = boto3.client("s3", "us-east-1")
        self.s3.create_bucket(Bucket="example-bucket")
        self.checklist: tuple[int, bytes] = (500, b"")
        self.cents_spent = 100

    def send(self, _session: requests.Session, request: requests.PreparedRequest, **_: object) -> requests.Response:
        response = requests.Response()
        if (request.url or "").startswith(DEEPINFRA_CHECKLIST_URL):
            response.status_code, response._content = self.checklist
        else:
            month = {"period": "2031.12", "total_cost": self.cents_spent, "items": []}
            response.status_code, response._content = 200, json.dumps({"months": [month]}).encode()
        return response

    def credit(self, dollars_left: float | None, *, recent: float = 0, suspended: bool = False) -> None:
        """What DeepInfra's checklist says; ``None`` refuses the key."""
        body = {
            "stripe_balance": -(dollars_left or 0) - recent,
            "recent": recent,
            "suspended": suspended,
            "limit": None,
            "suspend_reason": None,
            "email": True,
        }
        self.checklist = (401, b"") if dollars_left is None else (200, json.dumps(body).encode())

    def run_measured(
        self, cfg: SpendConfig, now: datetime
    ) -> tuple[str, list[Measurement], dict[str, str]]:
        store = DocumentStore(cfg, self.s3)
        measured, reported = monitor.measure(
            cfg, store, now, "run-1", lambda name: f"value-of-{name}", publish=True
        )
        expected = ("line:models", *(f"balance:{source.line}" for source in cfg.balances), "document")
        status, _, findings = derive(measured, expected, now, now)
        if reported and status != "error":
            store.save(reported)
        return status, measured, {finding["key"]: finding["detail"] for finding in findings}

    def run(self, cfg: SpendConfig, now: datetime) -> tuple[str, dict[str, str]]:
        status, _, findings = self.run_measured(cfg, now)
        return status, findings


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch):
    for name, value in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_REGION": "us-east-1"}.items():
        monkeypatch.setenv(name, value)
    with mock_aws():
        world = World()
        monkeypatch.setattr(requests.Session, "send", lambda session, request, **k: world.send(session, request, **k))
        yield world


def test_a_credit_draining_toward_zero_is_attention_before_it_runs_out(world: World) -> None:
    """The incident: a prepaid credit ran out overnight and nothing said so first."""
    cfg = config(credit=CREDIT)
    for hours, dollars in ((0, 50), (6, 40), (12, 30)):
        world.credit(dollars)
        status, findings = world.run(cfg, NOW + hours * HOUR)
    assert status == "attention"
    assert "$30.00 left, about 0.8 days at $40.00 a day" in findings["balance:models-credit"]


def test_a_healthy_credit_is_ok_and_its_first_reading_does_not_guess_a_burn(world: World) -> None:
    cfg = config(credit=CREDIT)
    world.credit(500)
    assert world.run(cfg, NOW) == ("ok", {})
    world.credit(499)
    assert world.run(cfg, NOW + 12 * HOUR) == ("ok", {})


def test_usage_not_yet_invoiced_is_taken_off_the_credit(world: World) -> None:
    world.credit(4, recent=100)
    status, findings = world.run(config(credit=CREDIT), NOW)
    assert status == "attention"
    assert "$4.00 left; the burn is not measured yet" in findings["balance:models-credit"]


def test_a_suspended_account_is_attention_whatever_its_balance(world: World) -> None:
    world.credit(500, suspended=True)
    status, findings = world.run(config(credit=CREDIT), NOW)
    assert status == "attention"
    assert "suspended" in findings["balance:models-credit"]


def readings(*points: tuple[float, float]) -> list[BalanceReading]:
    return [BalanceReading(at=NOW + hours * HOUR, usd=usd, suspended=False) for hours, usd in points]


def test_a_top_up_is_not_negative_spend() -> None:
    # 6 fell in the 11 hours since the top-up; what fell before it says nothing about the credit now.
    assert burn_per_day(readings((0, 10.0), (12, 4.0), (13, 104.0), (24, 98.0)), 6.0) == pytest.approx(6 / 11 * 24)


def test_the_burn_is_measured_after_the_last_top_up() -> None:
    points = ((0, 50.0), (6, 44.0), (7, 140.0), (13, 139.0), (14, 240.0), (26, 237.0))
    assert burn_per_day(readings(*points), 6.0) == pytest.approx(6.0)


def test_a_large_top_up_between_flat_readings_is_an_unknown_burn_not_nothing_spent() -> None:
    """A top-up hides the spend of its interval: flat readings around it do not show that nothing was spent."""
    points = ((0, 50.0), (12, 50.0), (13, 150.0), (25, 150.0), (37, 150.0))
    assert burn_per_day(readings(*points), 6.0) is None
    source = DeepInfraBalanceSource.model_validate(CREDIT)
    row = BalanceRow(key="models-credit", label="Models credit", status="ok", error=None, readings=readings(*points))
    measurement = state_deepinfra(source, row, NOW + 37 * HOUR)
    assert "the burn is not measured yet" in measurement.detail
    assert "nothing was spent" not in measurement.detail
    assert burn_per_day(readings((0, 50.0), (12, 50.0), (24, 50.0)), 6.0) == 0.0  # no top-up: nothing spent


def test_a_top_up_smaller_than_the_spend_reads_as_a_lower_burn() -> None:
    """The known limit, pinned: 6 spent in each 12 hours, with 2 topped up in the second interval, reads as
    16 over 36 hours. Balances alone cannot tell it apart; the floor still catches a credit near empty."""
    points = ((0, 50.0), (12, 44.0), (24, 40.0), (36, 34.0))
    assert burn_per_day(readings(*points), 6.0) == pytest.approx(16 / 36 * 24)


def test_spend_in_the_interval_of_a_top_up_does_not_dilute_the_burn() -> None:
    """Counting the top-up's 12 hours as time without spend would make a 6-a-day burn look like 4."""
    assert burn_per_day(readings((0, 50.0), (12, 47.0), (24, 141.0), (36, 138.0)), 6.0) == pytest.approx(6.0)


def test_a_gap_in_the_readings_counts_its_whole_length() -> None:
    """Missed runs: the fall across the gap is spread over the gap, not over one cadence."""
    assert burn_per_day(readings((0, 50.0), (1, 49.0), (11, 39.0), (12, 38.0)), 6.0) == pytest.approx(24.0)


def test_a_gap_that_holds_a_top_up_does_not_count_toward_a_measured_burn() -> None:
    assert burn_per_day(readings((0, 50.0), (1, 49.0), (11, 139.0)), 6.0) is None
    assert burn_per_day(readings((0, 50.0), (1, 49.0), (11, 139.0), (17, 133.0)), 6.0) == pytest.approx(24.0)


def test_a_burn_that_stays_unknown_past_its_window_is_unknown_not_ok(world: World) -> None:
    """Readings too sparse to measure a burn must not leave a draining credit reading ok for good."""
    cfg = config(credit={**CREDIT, "burn_days": 1.0, "min_burn_hours": 12.0})
    world.credit(500)
    assert world.run(cfg, NOW) == ("ok", {})  # a first reading: the burn is not known yet, and that is fine
    world.credit(None)
    for hours in range(1, 25):  # the key is refused for a day, so that first reading leaves the window
        world.run(cfg, NOW + hours * HOUR)
    world.credit(490)
    status, findings = world.run(cfg, NOW + 25 * HOUR)
    assert status == "error"
    assert (
        "the burn is not measured yet, and has not been since 2031-12-14 15:00 UTC" in findings["balance:models-credit"]
    )
    for hours in range(26, 38):  # read each hour again: after 12 hours of readings the burn is measured
        status, findings = world.run(cfg, NOW + hours * HOUR)
    assert (status, findings) == ("ok", {})


@pytest.mark.parametrize(
    "answer",
    [
        (401, b""),
        (200, b"{}"),
        (200, b'{"stripe_balance": "x", "recent": 0, "suspended": false}'),
        (200, b'{"stripe_balance": -50000, "recent": 0}'),
    ],
)
def test_a_balance_never_read_is_unknown_not_healthy(world: World, answer: tuple[int, bytes]) -> None:
    world.checklist = answer
    status, findings = world.run(config(credit=CREDIT), NOW)
    assert status == "error"
    assert "no good reading" in findings["balance:models-credit"]


def test_an_unreadable_balance_stands_on_its_last_reading_then_goes_unknown(world: World) -> None:
    cfg = config(credit=CREDIT)
    world.credit(500)
    world.run(cfg, NOW)
    world.credit(None)
    assert world.run(cfg, NOW + HOUR) == ("ok", {})
    status, findings = world.run(cfg, NOW + 4 * HOUR)
    assert status == "error"
    assert "read too long ago" in findings["balance:models-credit"]


def test_a_recorded_credit_is_estimated_from_its_record_and_burn(world: World) -> None:
    status, findings = world.run(config(recorded=RECORDED), NOW)  # 40 - 2 days x 4 = 32: 8 days
    assert (status, findings) == ("ok", {})
    status, findings = world.run(config(recorded=RECORDED), NOW + 6 * 24 * HOUR)  # 8 days on: 40 - 32 = 8, 2 days left
    assert status == "attention"
    assert "about $8.00 left, about 2.0 days" in findings["balance:chat-credit"]


def test_a_forgotten_record_fails_closed_to_unknown(world: World) -> None:
    status, findings = world.run(config(recorded=RECORDED), NOW + 6 * 24 * HOUR)
    assert status == "attention"
    status, findings = world.run(config(recorded={**RECORDED, "burn_usd_per_day": 0.0}), NOW + 6 * 24 * HOUR)
    assert status == "ok"
    status, findings = world.run(config(recorded=RECORDED), NOW + 9 * 24 * HOUR)
    assert status == "error"
    assert "record it again" in findings["balance:chat-credit"]


def test_a_credit_about_to_expire_is_attention_even_when_full(world: World) -> None:
    cfg = config(recorded={**RECORDED, "burn_usd_per_day": 0.0, "expires_on": "2031-12-16"})
    status, findings = world.run(cfg, NOW)
    assert status == "attention"
    assert "expires on 2031-12-16" in findings["balance:chat-credit"]
    assert config(recorded={**RECORDED, "expires_on": date(2032, 1, 30).isoformat()}).balances


@pytest.mark.parametrize(
    ("warn_days", "expires_on"),
    [(1, "2031-12-15"), (3, "2031-12-17")],
    ids=["warn_days 1, the day before", "exactly warn_days left"],
)
def test_a_credit_expiring_exactly_warn_days_from_now_is_attention(warn_days: int, expires_on: str) -> None:
    """A strict comparison would warn a day late, and with warn_days 1 only on the day it expires."""
    source = RecordedBalanceSource.model_validate(
        {**RECORDED, "warn_days": warn_days, "burn_usd_per_day": 0.0, "expires_on": expires_on}, strict=False
    )
    measurement = state_recorded(source, NOW)
    assert measurement.state == "attention"
    assert f"expires on {expires_on}" in measurement.detail


def test_a_credit_expiring_after_warn_days_is_ok() -> None:
    source = RecordedBalanceSource.model_validate(
        {**RECORDED, "burn_usd_per_day": 0.0, "expires_on": "2031-12-18"}, strict=False
    )
    assert state_recorded(source, NOW).state == "ok"


@pytest.mark.parametrize("min_burn_hours", [168.0, 84.5, 200.0])
def test_a_burn_that_could_never_be_measured_is_refused(min_burn_hours: float) -> None:
    """At the whole window or more, readings never span it (and a late run breaks equality), so the burn would
    never be known and only the floor would ever warn."""
    with pytest.raises(ValidationError, match="min_burn_hours must be at most half of burn_days"):
        config(credit={**CREDIT, "min_burn_hours": min_burn_hours})


def test_a_fractional_warn_days_is_refused() -> None:
    """Expiry is compared in whole days: 2.5 would be read as 2 or 3 depending on the comparison."""
    with pytest.raises(ValidationError, match="warn_days"):
        config(recorded={**RECORDED, "warn_days": 2.5})


def test_a_burn_measured_over_half_its_window_is_accepted() -> None:
    assert config(credit={**CREDIT, "min_burn_hours": 84.0}).balances


def test_a_balance_and_a_budget_line_may_share_a_name(world: World) -> None:
    """The two are different measurements: neither may hide the other."""
    world.cents_spent = 1700
    world.credit(4)
    status, findings = world.run(config(credit={**CREDIT, "line": "models"}), NOW)
    assert status == "attention"
    assert "It passed 80%" in findings["line:models"]
    assert "$4.00 left" in findings["balance:models"]


def test_a_config_written_before_balances_existed_still_loads() -> None:
    cfg = SpendConfig.model_validate(
        {
            "check_id": "example-spend",
            "checks_bucket": "example-bucket",
            "cadence_minutes": 60,
            "grace_minutes": 30,
            "document": "s3://example-bucket/spend/",
            "sources": [LINE],
        }
    )
    assert cfg.balances == []


def test_a_balance_configured_twice_is_refused() -> None:
    with pytest.raises(ValidationError, match="configured twice"):
        config(one=CREDIT, two=CREDIT)


def test_a_document_written_before_balances_existed_is_still_read(world: World) -> None:
    world.s3.put_object(
        Bucket="example-bucket",
        Key="spend/2031-12.json",
        Body=json.dumps(
            {
                "period": "2031-12",
                "as_of": "2031-12-14T14:00:00Z",
                "check_id": "example-spend",
                "run_id": "old",
                "providers": [],
            }
        ).encode(),
    )
    world.credit(500)
    assert world.run(config(credit=CREDIT), NOW) == ("ok", {})


def test_a_recorded_credit_written_in_yaml_is_read_as_written() -> None:
    """A person records the balance in the deployed YAML; a bare YAML timestamp or date must not be refused."""
    text = (
        "check_id: example-spend\nchecks_bucket: example-bucket\ncadence_minutes: 60\ngrace_minutes: 30\n"
        "document: s3://example-bucket/spend/\nsources: [{meter: deepinfra, line: models, label: Models, "
        "secret: /example/models, budget_usd: 20.0, alert_at_percent: [80.0], max_unread_hours: 3.0}]\n"
        "balances:\n  - {meter: recorded_balance, line: chat-credit, label: Chat credit, warn_days: 3, "
        "floor_usd: 2.0, balance_usd: 40.0, recorded_at: 2031-12-12T15:00:00Z, burn_usd_per_day: 4.0, "
        "max_record_days: 10.0, expires_on: 2032-01-30}\n"
    )
    (credit,) = SpendConfig.model_validate(safe_load_unique(text)).balances
    assert credit.meter == "recorded_balance"
    assert credit.recorded_at == datetime(2031, 12, 12, 15, tzinfo=timezone.utc)


def test_the_burn_history_survives_the_first_of_the_month(world: World) -> None:
    """Each month has its own document: the 1st's run must still measure the burn from last month's readings."""
    cfg = config(credit=CREDIT)
    for at, dollars in (
        (datetime(2031, 12, 31, 18, tzinfo=timezone.utc), 50),
        (datetime(2031, 12, 31, 23, tzinfo=timezone.utc), 45),
        (datetime(2032, 1, 1, 5, tzinfo=timezone.utc), 40),
    ):
        world.credit(dollars)
        _, findings = world.run(cfg, at)
    assert "$40.00 left, about 1.8 days" in findings["balance:models-credit"]
    january = json.loads(world.s3.get_object(Bucket="example-bucket", Key="spend/2032-01.json")["Body"].read())
    assert len(january["balances"][0]["readings"]) == 3


def test_a_record_written_with_an_offset_is_stated_in_utc(world: World) -> None:
    status, findings = world.run(
        config(recorded={**RECORDED, "recorded_at": "2031-12-12T17:00:00+02:00"}), NOW + 9 * 24 * HOUR
    )
    assert status == "error"
    assert "recorded at 2031-12-12 15:00 UTC" in findings["balance:chat-credit"]


def test_an_expired_credit_is_attention_with_nothing_left(world: World) -> None:
    status, findings = world.run(config(recorded={**RECORDED, "expires_on": "2031-12-13"}), NOW)
    assert status == "attention"
    assert "expired on 2031-12-13, so nothing is left" in findings["balance:chat-credit"]


def test_a_recorded_credit_with_no_burn_does_not_claim_a_measurement(world: World) -> None:
    cfg = config(recorded={**RECORDED, "burn_usd_per_day": 0.0, "floor_usd": 50.0})
    status, findings = world.run(cfg, NOW)
    assert status == "attention"
    assert "no burn is expected" in findings["balance:chat-credit"]
    assert "nothing was spent" not in findings["balance:chat-credit"]


def test_a_burn_window_shorter_than_the_unread_window_is_refused() -> None:
    with pytest.raises(ValidationError, match="burn_days must cover max_unread_hours"):
        config(credit={**CREDIT, "burn_days": 0.1})

def _pages(measured: list[Measurement]) -> bool:
    return next(item.pages for item in measured if item.key == "balance:models-credit")


def test_a_low_credit_pages_once_and_stays_attention_while_low(world: World) -> None:
    """The incident: a low credit paged on every hourly run until it was topped up."""
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    assert world.run(cfg, NOW)[0] == "ok"
    for hours, dollars, expected_pages in ((6, 47, True), (7, 46, False), (8, 45, False)):
        world.credit(dollars)
        status, measured, _ = world.run_measured(cfg, NOW + hours * HOUR)
        assert status == "attention"
        assert _pages(measured) is expected_pages


def test_a_top_up_ends_the_low_spell_and_the_next_low_run_pages_again(world: World) -> None:
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)
    assert _pages(world.run_measured(cfg, NOW + 6 * HOUR)[1]) is True
    world.credit(500)
    assert world.run(cfg, NOW + 7 * HOUR)[0] == "ok"
    world.credit(440)
    status, measured, _ = world.run_measured(cfg, NOW + 13 * HOUR)
    assert status == "attention"
    assert _pages(measured) is True


def test_returning_to_ok_ends_the_low_spell_without_a_top_up(world: World) -> None:
    strict = config(credit={**CREDIT, "warn_days": 30})
    relaxed = config(credit={**CREDIT, "warn_days": 0})
    world.credit(50)
    world.run(strict, NOW)
    world.credit(47)
    assert _pages(world.run_measured(strict, NOW + 6 * HOUR)[1]) is True
    world.credit(46)
    # Stop before the post-publication write. Recovery belongs to the first save.
    measured, _ = monitor.measure(
        relaxed, DocumentStore(relaxed, world.s3), NOW + 7 * HOUR, "recovery", str, publish=True
    )
    assert next(m.state for m in measured if m.key == "balance:models-credit") == "ok"
    world.credit(45)
    status, measured, _ = world.run_measured(strict, NOW + 8 * HOUR)
    assert status == "attention"
    assert _pages(measured) is True


def test_a_floor_crossed_while_low_pages_on_every_run(world: World) -> None:
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)
    assert _pages(world.run_measured(cfg, NOW + 6 * HOUR)[1]) is True
    for hours, dollars in ((7, 4.0), (8, 3.9)):
        world.credit(dollars)
        status, measured, _ = world.run_measured(cfg, NOW + hours * HOUR)
        assert status == "attention"
        assert _pages(measured) is True


def test_a_suspension_while_low_pages_on_every_run(world: World) -> None:
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)
    assert _pages(world.run_measured(cfg, NOW + 6 * HOUR)[1]) is True
    for hours, dollars in ((7, 46.0), (8, 45.0)):
        world.credit(dollars, suspended=True)
        status, measured, _ = world.run_measured(cfg, NOW + hours * HOUR)
        assert status == "attention"
        assert _pages(measured) is True


def test_a_low_run_that_was_not_published_pages_again(world: World) -> None:
    """A kill or failed publish after the first document write must not consume the only page."""
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)
    store = DocumentStore(cfg, world.s3)
    measured, reported = monitor.measure(
        cfg, store, NOW + 6 * HOUR, "run-1", lambda name: f"value-of-{name}", publish=True
    )
    assert _pages(measured) is True
    stored = json.loads(world.s3.get_object(Bucket="example-bucket", Key="spend/2031-12.json")["Body"].read())
    assert stored["balances"][0]["low_paged"] is False
    assert reported is not None
    # The record was never published, so the reported document was never stored.
    world.credit(46)
    status, measured, _ = world.run_measured(cfg, NOW + 7 * HOUR)
    assert status == "attention"
    assert _pages(measured) is True
    world.credit(45)
    status, measured, _ = world.run_measured(cfg, NOW + 8 * HOUR)
    assert status == "attention"
    assert _pages(measured) is False


def test_a_published_page_whose_mark_write_failed_is_not_repeated(world: World) -> None:
    """A kill or failed on_published save after the record is stored must not repeat the page forever."""
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)
    store = DocumentStore(cfg, world.s3)
    measured, reported = monitor.measure(
        cfg, store, NOW + 6 * HOUR, "run-1", lambda name: f"value-of-{name}", publish=True
    )
    assert _pages(measured) is True and reported is not None
    world.s3.put_object(
        Bucket="example-bucket",
        Key="ops/checks/example-spend/latest.json",
        Body=json.dumps(
            {
                "status": "attention",
                "ran_at": (NOW + 6 * HOUR).isoformat(),
                "findings": [{"key": "balance:models-credit"}],
            }
        ).encode(),
    )
    world.credit(46)
    status, measured, _ = world.run_measured(cfg, NOW + 7 * HOUR)
    assert status == "attention"
    assert _pages(measured) is False
    stored = json.loads(world.s3.get_object(Bucket="example-bucket", Key="spend/2031-12.json")["Body"].read())
    assert stored["balances"][0]["low_paged"] is True
    world.credit(45)
    status, measured, _ = world.run_measured(cfg, NOW + 8 * HOUR)
    assert status == "attention"
    assert _pages(measured) is False


def _export(*records: object) -> bytes:
    return gzip.compress(json.dumps({"spend_records": list(records)}).encode())


def _record(
    consumer: object,
    spend: object,
    *,
    status: str = "success",
    served: str = "deepinfra/model",
) -> dict[str, object]:
    return {
        "consumer": consumer,
        "model_served": served,
        "started_at": (NOW + HOUR).isoformat(),
        "status": status,
        "spend_usd": spend,
    }


def _attribution(
    records: list[object],
    *,
    burn: float = 12.0,
    keys: list[str] | None = None,
    fetch: object = None,
    list_keys: object = None,
    suspended: bool = False,
) -> Measurement:
    source = DeepInfraBalanceSource.model_validate(
        {
            **CREDIT,
            "by_caller": {"prefix": "s3://example-bucket/router/", "provider_match": "deepinfra"},
        }
    )
    points = [
        BalanceReading(at=NOW, usd=50.0, suspended=False),
        BalanceReading(at=NOW + 12 * HOUR, usd=50.0 - burn, suspended=suspended),
    ]
    row = BalanceRow(key="models-credit", label="Models credit", status="ok", error=None, readings=points)
    reader = fetch if callable(fetch) else (lambda uri: _export(*records) if "12-14" in uri else _export())
    default_keys = ["router-spend-2031-12-14.json.gz", "router-spend-2031-12-15.json.gz"]
    lister = list_keys if callable(list_keys) else (lambda _uri: keys if keys is not None else default_keys)
    return state_deepinfra(source, row, NOW + 12 * HOUR, fetch=reader, list_keys=lister)


def test_caller_spend_names_the_top_callers_and_the_rest_in_whole_dollars() -> None:
    measurement = _attribution([_record("Praxis", 5.3), _record("Shipru", 1.4)])
    assert measurement.state == "attention"
    assert "Praxis $5, Shipru $1, not through the router $6" in measurement.detail


def test_caller_spend_with_no_records_in_the_window_puts_the_whole_burn_outside_the_router() -> None:
    measurement = _attribution([])
    assert "not through the router $12" in measurement.detail


def test_caller_spend_names_a_null_consumer_and_ignores_a_failed_record() -> None:
    measurement = _attribution(
        [_record(None, 2.0), _record("Failed", 100.0, status="error")]
    )
    assert "(unnamed) $2" in measurement.detail
    assert "Failed" not in measurement.detail


def test_caller_spend_never_reports_negative_spend_outside_the_router() -> None:
    records = [_record(name, 0.4) for name in ("a", "b", "c")]
    measurement = _attribution(records, burn=1.0)
    assert "not through the router $0" in measurement.detail


def test_caller_spend_names_five_callers_and_groups_the_rest_as_others() -> None:
    records = [_record(f"caller-{index}", float(10 - index)) for index in range(7)]
    measurement = _attribution(records, burn=50.0)
    assert "caller-0 $10, caller-1 $9, caller-2 $8, caller-3 $7, caller-4 $6" in measurement.detail
    assert "others $9" in measurement.detail
    assert "not through the router $1" in measurement.detail
    assert "caller-5" not in measurement.detail


def test_caller_spend_filters_on_the_served_model() -> None:
    records = [_record("Other", 5.0, served="openai/model"), _record("Mine", 1.0)]
    measurement = _attribution(records)
    assert "Other" not in measurement.detail
    assert "Mine $1" in measurement.detail
    assert "not through the router $11" in measurement.detail


def test_fractional_costs_do_not_leave_a_spurious_dollar_outside_the_router() -> None:
    measurement = _attribution([_record("caller", 0.1)], burn=0.1)
    assert "not through the router $0" in measurement.detail


def test_small_callers_are_subtracted_before_rounding_the_remainder() -> None:
    measurement = _attribution([_record(name, 0.4) for name in "abcde"], burn=3)
    assert "not through the router $1" in measurement.detail


def test_old_duplicate_exports_are_neither_counted_nor_fetched() -> None:
    def fetch(uri: str) -> bytes:
        assert "12-13" not in uri
        return _export()

    keys = [f"router-spend-2031-12-{day}.json.gz" for day in ("13", "13T010000Z", "14", "15")]
    assert "not through the router $12" in _attribution([], keys=keys, fetch=fetch).detail


@pytest.mark.parametrize("extra", ["export", "2031-02-30", "2031-12-14T010000Z"])
def test_an_ambiguous_extra_export_invalidates_the_breakdown(extra: str) -> None:
    keys = [f"router-spend-{day}.json.gz" for day in ("2031-12-14", "2031-12-15", extra)]
    assert "caller spend could not be read" in _attribution([], keys=keys).detail


@pytest.mark.parametrize(
    "failure",
    [
        {"list_keys": lambda _uri: (_ for _ in ()).throw(SpendError("S3 answered AccessDenied"))},
        {"fetch": lambda _uri: (_ for _ in ()).throw(SpendError("S3 answered AccessDenied"))},
        {"fetch": lambda _uri: b"not a gzip export"},
        {"keys": []},
        {"keys": ["router-spend-2031-12-01.json.gz"]},
        {"keys": ["router-spend-2031-12-14.json.gz"]},
        {"keys": ["router-spend-2031-12-15.json.gz"]},
        {"records": [_record("Bad", 1, status="")]},
        {"records": [_record("Bad", 1, served=" ")]},
        {"records": [{k: v for k, v in _record(None, 1).items() if k != "consumer"}]},
        {"fetch": lambda _uri: gzip.compress(b'{"spend_records": [], "spend_records": []}')},
        {"records": [_record("Bad", 10**400)]},
        {"records": [_record("Bad", -1.0)]},
        {"records": [{**_record("Bad", 1.0), "started_at": "not a time"}]},
        {"records": [{**_record("Bad", 1.0), "status": 1}]},
        {"records": [{"status": "success", "model_served": "deepinfra/model", "started_at": NOW.isoformat(),
                      "spend_usd": 1.0, "consumer": ["bad"]}]},
    ],
    ids=[
        "list fails",
        "fetch fails",
        "corrupt export",
        "no exports",
        "stale export",
        "missing final day",
        "missing first day",
        "empty status",
        "blank model",
        "missing consumer",
        "duplicate JSON key",
        "oversized spend",
        "negative spend",
        "bad started_at",
        "bad status",
        "bad consumer",
    ],
)
def test_caller_spend_fails_closed_when_the_export_is_missing_or_unreadable(failure: dict[str, object]) -> None:
    kwargs = {key: value for key, value in failure.items() if key != "records"}
    measurement = _attribution(failure.get("records", []), **kwargs)
    assert measurement.state == "attention" and measurement.pages
    assert "caller spend could not be read" in measurement.detail
    assert "not through the router" not in measurement.detail
    assert _attribution(failure.get("records", []), burn=1, **kwargs).state == "unknown"


def test_caller_spend_failure_does_not_suppress_a_floor_or_suspension_page() -> None:
    failure = {"list_keys": lambda _uri: (_ for _ in ()).throw(SpendError("S3 answered AccessDenied"))}
    floor = _attribution([], burn=47.0, **failure)
    assert floor.state == "attention" and floor.pages is True
    assert "caller spend could not be read" in floor.detail
    suspended = _attribution([], burn=12.0, suspended=True, **failure)
    assert suspended.state == "attention" and suspended.pages is True
    assert "caller spend could not be read" in suspended.detail


@pytest.mark.parametrize("existing", [False, True])
def test_overlapping_low_runs_can_only_publish_one_warning(
    world: World, monkeypatch: pytest.MonkeyPatch, existing: bool
) -> None:
    monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
    cfg = config(credit={**CREDIT, "warn_days": 30})
    world.credit(50)
    world.run(cfg, NOW)
    world.credit(47)

    if existing:
        record = build(check_id=cfg.check_id, label="Spend", status="ok", summary="ok",
                       cadence_minutes=cfg.cadence_minutes, now=NOW)
        assert emit(record, bucket=cfg.checks_bucket) is not None

    def start(at: datetime):
        store = DocumentStore(cfg, world.s3)
        measured, _ = monitor.measure(cfg, store, at, "run", str, publish=True)
        status, summary, findings = derive(measured, tuple(m.key for m in measured), at, at)
        assert status == "attention" and _pages(measured)
        record = build(
            check_id=cfg.check_id, label="Spend", cadence_minutes=cfg.cadence_minutes,
            status=status, summary=summary, findings=findings, now=at,
        )
        return lambda: emit(record, bucket=cfg.checks_bucket, previous_etag=lambda: store.previous_etag)

    first = start(NOW + 6 * HOUR)
    second = start(NOW + 6 * HOUR + timedelta(seconds=1))
    assert first() is not None
    assert second() is None
    assert not _pages(world.run_measured(cfg, NOW + 7 * HOUR)[1])


def test_a_truncated_listing_without_a_token_is_not_complete(world: World, monkeypatch: pytest.MonkeyPatch) -> None:
    paginator = world.s3.get_paginator("list_objects_v2")
    monkeypatch.setattr(world.s3, "get_paginator", lambda _: paginator)
    monkeypatch.setattr(paginator, "paginate", lambda **_: [{"IsTruncated": True, "Contents": [{"Key": "one"}]}])
    with pytest.raises(SpendError, match="incomplete"):
        DocumentStore(config(credit=CREDIT), world.s3).list_keys("s3://example-bucket/router/")


def test_denied_record_read_after_a_failed_mark_cannot_erase_or_repeat_the_warning(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cfg = config(credit={**CREDIT, "warn_days": 30})
    monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
    monkeypatch.setattr(monitor, "ssm_secret", lambda name, region: "example")
    monkeypatch.setattr(monitor, "deepinfra", lambda *args: 1.0)
    path = tmp_path / "config.yaml"
    path.write_text(cfg.model_dump_json())
    args = ["--config", str(path), "--publish"]
    world.credit(50)
    world.run(cfg, datetime.now(timezone.utc) - 6 * HOUR)
    world.credit(47)
    real = BaseClient._make_api_call
    puts = 0

    def fail(client, operation, params):
        nonlocal puts
        if operation == "PutObject":
            puts += 1
        if (operation == "PutObject" and puts == 3) or (
            operation == "GetObject" and params["Key"].endswith("/latest.json") and puts
        ):
            raise ClientError({"Error": {"Code": "AccessDenied"}}, operation)
        return real(client, operation, params)

    with monkeypatch.context() as patch:
        patch.setattr(BaseClient, "_make_api_call", fail)
        assert monitor.main(args) == 1
        assert puts == 3
        assert monitor.main(args) == 1
        assert puts == 3
    assert monitor.main(args) == ATTENTION_EXIT
