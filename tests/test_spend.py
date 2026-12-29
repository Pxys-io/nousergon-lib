"""The spend monitor. Each test names the production failure it catches. All names and figures are invented."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import cast
from unittest.mock import patch

import boto3
import pytest
import requests
import yaml
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from hypothesis import given
from hypothesis import strategies as st
from moto import mock_aws

from nousergon_lib.fleet_check_result import ALLOW_TEST_WRITES_ENV, emit
from nousergon_lib.run_check import PAGING_EXIT, derive
from nousergon_lib.spend import monitor
from nousergon_lib.spend.meters import DEEPINFRA_USAGE_URL
from nousergon_lib.spend.models import DeepInfraSource, Document, LastRead, Row, SpendConfig, SpendError
from nousergon_lib.spend.store import DocumentStore

NOW = datetime(2031, 12, 14, 15, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def line(name: str, **change: object) -> dict[str, object]:
    return {"meter": "deepinfra", "line": name, "label": name.title(), "secret": f"/example/{name}",
            "budget_usd": 20.0, "alert_at_percent": [80.0, 100.0], "max_unread_hours": 3.0, **change}


CONFIG = {
    "check_id": "example-spend", "checks_bucket": "example-bucket", "cadence_minutes": 60, "grace_minutes": 30,
    "document": "s3://example-bucket/spend/", "sources": [line("models"), line("images")],
}


class World:
    """DeepInfra's answers and a real S3 API (moto), which enforces conditional writes."""

    def __init__(self) -> None:
        self.s3 = boto3.client("s3", "us-east-1")
        self.s3.create_bucket(Bucket="example-bucket")
        self.answers: dict[str, tuple[int, bytes]] = {}
        self.urls: list[str | None] = []
        self.config = SpendConfig.model_validate(CONFIG)

    def send(self, _session: requests.Session, request: requests.PreparedRequest, **_: object) -> requests.Response:
        self.urls.append(request.url)
        response = requests.Response()
        response.status_code, response._content = self.answers[request.headers["Authorization"]]
        return response

    def bill(self, now: datetime, **cents: object) -> None:
        """What DeepInfra bills each line; ``None`` refuses its key, bytes are a raw answer."""
        for name, value in {"models": 100, "images": 100, **cents}.items():
            month = {"period": now.strftime("%Y.%m"), "total_cost": value, "items": []}
            body = value if isinstance(value, bytes) else json.dumps({"months": [month]}).encode()
            self.answers[f"Bearer value-of-/example/{name}"] = (401 if value is None else 200, body)

    def run(self, now: datetime, *, publish: bool = True, store: DocumentStore | None = None,
            **cents: object) -> tuple[str, dict[str, str]]:
        """One run: the verdict and its findings."""
        self.bill(now, **cents)
        store = store or DocumentStore(self.config, self.s3)
        measured, reported = monitor.measure(self.config, store, now, "run-1", lambda name: f"value-of-{name}",
                                             publish=publish)
        status, _, findings = derive(measured, ("line:models", "line:images", "document"), now, now)
        if reported and status != "error":  # as run_check does
            store.save(reported)
        assert "value-of" not in str(measured)
        return status, {finding["key"]: finding["detail"] for finding in findings}

    def raw(self, period: str = "2031-12") -> bytes:
        return self.s3.get_object(Bucket="example-bucket", Key=f"spend/{period}.json")["Body"].read()

    def put(self, document: dict[str, object], period: str = "2031-12") -> bytes:
        body = json.dumps(document).encode()
        self.s3.put_object(Bucket="example-bucket", Key=f"spend/{period}.json", Body=body)
        return body


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch):
    for name, value in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_REGION": "us-east-1"}.items():
        monkeypatch.setenv(name, value)
    with mock_aws():
        world = World()
        monkeypatch.setattr(requests.Session, "send", lambda session, request, **k: world.send(session, request, **k))
        yield world


def praxis_spend(document: bytes, provider: str, now: datetime) -> tuple[float, str] | None:
    """The admission rule of the document's reader, praxis ``budget.rollup_meter``: the row's spend and
    its age stamp, or ``None`` for unknown, which admits nothing."""
    doc = json.loads(document)
    row = next((r for r in doc["providers"] if r["key"] == provider), None)
    if doc["period"] != now.strftime("%Y-%m") or row is None or row["status"] != "ok":
        return None
    return row["mtd_cost_usd"], doc["as_of"]


def test_deepinfra_cents_reach_the_reader_as_dollars_with_the_run_time(world: World) -> None:
    assert world.run(NOW, models=283) == ("ok", {})
    assert praxis_spend(world.raw(), "models", NOW) == (2.83, "2031-12-14T15:00:00Z")
    assert world.urls[0] == f"{DEEPINFRA_USAGE_URL}?from=2031.12"


@pytest.mark.parametrize("answer", [
    None, "283", 2.5, True, -1, b"", b"{}", b'{"months": []}', b'{"months": [{"period": "2031.12"}]}',
    b'{"months": [{"total_cost": 283}]}', b'{"months": [{"period": "2031.11", "total_cost": 283}]}',
    b'{"months": [{"period": "2031.12", "total_cost": 283}, {"period": "2031.12", "total_cost": 1}]}',
    b'{"months": [{"period": "2031.12", "total_co',
])
def test_a_failed_read_is_unknown_to_the_reader_not_zero_and_not_the_old_figure(world: World, answer: object) -> None:
    world.run(NOW, models=283)
    world.run(NOW + HOUR, models=answer)
    assert praxis_spend(world.raw(), "models", NOW) is None
    assert praxis_spend(world.raw(), "images", NOW) == (1.0, "2031-12-14T16:00:00Z")


def test_a_line_over_budget_does_not_stay_red_and_hide_the_next_one(world: World) -> None:
    assert world.run(NOW, models=1500) == ("ok", {})
    status, findings = world.run(NOW + HOUR, models=2100)
    assert (status, list(findings)) == ("attention", ["line:models"])
    assert "$21.00 of $20.00, 105% of the month's budget. It passed 80%, 100%" in findings["line:models"]
    assert world.run(NOW + 2 * HOUR, models=2150) == ("ok", {})
    status, findings = world.run(NOW + 3 * HOUR, models=2200, images=1600)
    assert (status, list(findings)) == ("attention", ["line:images"])


def test_two_lines_that_cross_in_one_run_are_both_reported(world: World) -> None:
    world.run(NOW)
    assert list(world.run(NOW + HOUR, models=1600, images=2000)[1]) == ["line:images", "line:models"]


def test_a_crossing_that_was_not_reported_yet_is_reported_even_when_the_line_is_now_unread(world: World) -> None:
    world.bill(NOW, models=2100)
    monitor.measure(world.config, DocumentStore(world.config, world.s3), NOW, "run-1", lambda name: f"value-of-{name}",
                    publish=True)  # killed here, before the record
    status, findings = world.run(NOW + HOUR, models=None)
    assert status == "attention" and "not read (HTTP 401" in findings["line:models"]
    assert "It passed 80%, 100%" in findings["line:models"]
    assert world.run(NOW + 2 * HOUR, models=2100) == ("ok", {})


def test_a_dip_to_zero_is_not_stored_and_does_not_repeat_the_crossing(world: World) -> None:
    world.run(NOW, models=2100)
    assert world.run(NOW + HOUR, models=0)[0] == "ok"  # unread, and stated from the last good reading
    assert praxis_spend(world.raw(), "models", NOW) is None
    assert world.run(NOW + 2 * HOUR, models=2100) == ("ok", {})


def test_a_raised_budget_can_be_passed_again(world: World) -> None:
    world.run(NOW, models=2100)
    world.config = SpendConfig.model_validate({**CONFIG, "sources": [line("models", budget_usd=100.0), line("images")]})
    assert world.run(NOW + HOUR, models=2100) == ("ok", {})
    assert "It passed 80%:" in world.run(NOW + 2 * HOUR, models=8100)[1]["line:models"]


def test_a_first_reading_of_the_month_that_is_already_over_is_reported(world: World) -> None:
    assert world.run(NOW, models=2100)[0] == "attention"  # a new install: no document at all
    january = datetime(2032, 1, 2, tzinfo=timezone.utc)
    assert "It passed 80%, 100%" in world.run(january, models=2100)[1]["line:models"]
    assert world.run(january + HOUR, models=2100) == ("ok", {})


def test_a_document_the_caller_may_not_read_is_not_taken_for_a_first_run(world: World) -> None:
    world.run(NOW, models=2100)
    stored = world.raw()
    store = DocumentStore(world.config, world.s3)
    denied = ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")
    with patch.object(world.s3, "get_object", side_effect=denied):
        status, findings = world.run(NOW + HOUR, store=store, models=2100)
    assert status == "error" and "S3 answered AccessDenied" in findings["document"]
    with pytest.raises(SpendError, match="is not known"):
        store.save(Document.model_validate_json(stored))
    assert world.raw() == stored


def test_a_lost_document_repeats_a_crossing_and_never_hides_one(world: World) -> None:
    world.run(NOW, models=2100)
    world.s3.delete_object(Bucket="example-bucket", Key="spend/2031-12.json")
    assert world.run(NOW + HOUR, models=2100)[0] == "attention"


def test_a_budget_lowered_below_what_is_spent_is_reported(world: World) -> None:
    world.run(NOW, models=1500)
    world.config = SpendConfig.model_validate({**CONFIG, "sources": [line("models", budget_usd=10.0), line("images")]})
    assert "It passed 80%, 100%" in world.run(NOW + HOUR, models=1500)[1]["line:models"]


@given(st.lists(st.floats(0, 500), min_size=1, max_size=12), st.lists(st.floats(0.1, 400), min_size=1, max_size=4))
def test_however_many_runs_are_missed_each_threshold_is_reported_once(costs: list[float], thresholds: list[float]) -> None:
    source = DeepInfraSource.model_validate(line("models", alert_at_percent=thresholds))
    upto, reported = 0.0, []
    for cost in sorted(costs):
        read = LastRead(at=NOW, mtd_cost_usd=cost, budget_usd=100.0)
        row = Row(key="models", label="Models", status="ok", mtd_cost_usd=cost, budget_usd=100.0, error=None,
                  last_read=read, reported_percent=upto)
        if found := monitor.passed(source, row, NOW):
            reported, upto = reported + found, read.percent
    assert reported == [percent for percent in sorted(thresholds) if percent <= read.percent]


@pytest.mark.parametrize("damage", [
    {"period": "2031-10"}, {"check_id": "another"}, {"providers": None}, {"as_of": "2031-12-14T15:00:00"},
    {"unheard_of": 1}, {"providers": [{"key": "models"}]},
])
def test_an_unreadable_document_is_an_error_and_never_no_previous_reading(world: World, damage: dict[str, object]) -> None:
    world.run(NOW, models=2100)
    stored = world.put({**json.loads(world.raw()), **damage})
    status, findings = world.run(NOW + HOUR, models=2100)
    assert (status, sorted(findings)) == ("error", ["document", "line:images", "line:models"])
    assert "$21.00 of $20.00" in findings["line:models"] and "passed" not in findings["line:models"]
    assert world.raw() == stored


def test_an_overtaken_run_does_not_put_its_older_figures_back(world: World) -> None:
    world.run(NOW)
    old = DocumentStore(world.config, world.s3)
    slow_load = old.load

    def load_then_wait(now: datetime) -> Document | None:
        found = slow_load(now)
        world.run(NOW + HOUR, models=1500)
        return found

    old.load = load_then_wait  # type: ignore[method-assign]
    status, findings = world.run(NOW + timedelta(minutes=1), store=old, models=200)
    assert status == "error" and "S3 answered PreconditionFailed" in findings["document"]
    assert praxis_spend(world.raw(), "models", NOW) == (15.0, "2031-12-14T16:00:00Z")


def test_two_first_runs_do_not_overwrite_each_other(world: World) -> None:
    late = DocumentStore(world.config, world.s3)
    assert late.load(NOW) is None
    world.run(NOW)
    document = Document.model_validate_json(world.raw())
    with pytest.raises(SpendError, match="PreconditionFailed"):
        late.save(document)


def test_a_crossing_that_could_not_be_stored_is_reported_again(world: World) -> None:
    store = DocumentStore(world.config, world.s3)

    def fail(document: Document) -> None:
        raise ConnectionError("secret-host refused")

    store.save = fail  # type: ignore[method-assign]
    status, findings = world.run(NOW, store=store, models=2100)
    assert status == "error" and "It passed" in findings["line:models"]
    assert "ConnectionError at" in findings["document"] and "secret-host" not in findings["document"]
    assert world.run(NOW + HOUR, models=2100)[0] == "attention"


def test_a_blip_is_not_an_alarm_but_a_blind_meter_is_even_across_a_month_end(world: World) -> None:
    start = datetime(2031, 12, 31, 22, tzinfo=timezone.utc)
    seen = [world.run(start + hour * HOUR, models=100 if hour == 0 else None)[0] for hour in range(6)]
    assert seen == ["ok", "ok", "ok", "ok", "error", "error"]


def test_a_line_that_was_never_read_is_an_error_at_once(world: World) -> None:
    status, findings = world.run(NOW, models=None)
    assert status == "error" and "no good reading (HTTP 401" in findings["line:models"]


def test_a_dry_run_writes_nothing(world: World) -> None:
    assert world.run(NOW, publish=False)[0] == "ok"
    assert "Contents" not in world.s3.list_objects_v2(Bucket="example-bucket")


def test_the_command_reads_the_key_by_its_full_name_and_publishes_only_when_told(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
    path = tmp_path / "config.yaml"
    path.write_text(json.dumps(CONFIG))
    for name in ("models", "images"):
        boto3.client("ssm", "us-east-1").put_parameter(
            Name=f"/example/{name}", Value=f"value-of-/example/{name}", Type="SecureString")
    world.bill(datetime.now(timezone.utc))
    assert monitor.main(["--config", str(path)]) == 1
    assert "Contents" not in world.s3.list_objects_v2(Bucket="example-bucket")
    assert monitor.main(["--config", str(path), "--publish"]) == 0
    record = world.s3.get_object(Bucket="example-bucket", Key="ops/checks/example-spend/latest.json")
    assert json.loads(record["Body"].read())["status"] == "ok"


class DailyRuns:
    def __init__(self, world: World, monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
        self.world, self.path = world, path
        self.now = NOW
        self.configure()
        monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
        monkeypatch.setattr(monitor, "ssm_secret", lambda name, region: f"value-of-{name}")
        from nousergon_lib import run_check

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return self.now.astimezone(tz)

        monkeypatch.setattr(monitor, "datetime", Clock)
        monkeypatch.setattr(run_check, "datetime", Clock)

    def configure(self, threshold: float | None = 10) -> None:
        self.path.write_text(json.dumps({**CONFIG, "sources": [
            line("models", budget_usd=100, daily_alert_usd=threshold), line("images", max_unread_hours=0.5),
        ]}))

    def run(self, now: datetime, **cents: object) -> int:
        self.now = now
        self.world.bill(now, **cents)
        return monitor.main(["--config", str(self.path), "--publish"])

    def record(self) -> dict:
        return json.loads(self.world.s3.get_object(
            Bucket="example-bucket", Key="ops/checks/example-spend/latest.json",
        )["Body"].read())

    def daily(self) -> list[str]:
        return [finding["detail"] for finding in self.record()["findings"] if finding["key"] == "daily:models"]

    def row(self, period: str = "2031-12") -> dict:
        return json.loads(self.world.raw(period))["providers"][0]


@pytest.fixture
def daily(world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> DailyRuns:
    return DailyRuns(world, monkeypatch, tmp_path / "daily.yaml")


@pytest.mark.parametrize("existing", [False, True])
@pytest.mark.parametrize("fail_first_put", [False, True])
def test_failed_write_does_not_move_the_first_daily_reading(
    daily: DailyRuns, existing: bool, fail_first_put: bool,
) -> None:
    if existing:
        assert daily.run(NOW - timedelta(days=1), models=3500) == 0
    real = BaseClient._make_api_call
    failed = False

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        nonlocal failed
        if operation == "PutObject" and not failed and (fail_first_put or params["Key"] == "spend/2031-12.json"):
            failed = True
            raise ClientError({"Error": {"Code": "SlowDown"}}, operation)
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", call):
        assert daily.run(NOW, models=4000) == 1
    assert daily.record()["status"] == "error"
    assert daily.run(NOW + HOUR, models=5000) == PAGING_EXIT
    assert daily.row()["day_start_mtd_usd"] == 40
    assert daily.daily() == ["Models: $10.00 spent today (UTC), over the $10.00 daily warning"]
    assert daily.run(NOW + 2 * HOUR, models=5100) == 0


def test_a_dry_run_cannot_set_the_daily_baseline(daily: DailyRuns) -> None:
    daily.world.bill(NOW, models=4000)
    assert monitor.main(["--config", str(daily.path)]) == 1
    assert "Contents" not in daily.world.s3.list_objects_v2(Bucket="example-bucket")
    assert daily.run(NOW + HOUR, models=5000) == 0
    assert daily.row()["day_start_mtd_usd"] == 50


def test_a_damaged_first_reading_cannot_be_replaced_with_a_later_baseline(daily: DailyRuns) -> None:
    key = "spend/daily/example-spend/2031-12-14/models.json"
    daily.world.s3.put_object(Bucket="example-bucket", Key=key, Body=b"{}")
    assert daily.run(NOW, models=5000) == 1
    assert daily.daily() == ["Models: today's spend is unknown"]
    assert daily.world.s3.get_object(Bucket="example-bucket", Key=key)["Body"].read() == b"{}"


def test_legacy_document_error_is_published_without_read_access_to_latest(daily: DailyRuns) -> None:
    daily.path.write_text(json.dumps(CONFIG))
    assert daily.run(NOW) == 0
    real = BaseClient._make_api_call
    reads = []

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if operation == "GetObject":
            reads.append(params["Key"])
            raise ClientError({"Error": {"Code": "AccessDenied"}}, operation)
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", call):
        assert daily.run(NOW + HOUR) == 1
    assert reads == ["spend/2031-12.json"]
    assert daily.record()["status"] == "error"
    assert any(finding["key"] == "document" for finding in daily.record()["findings"])


@pytest.mark.parametrize("baseline", [4000, 5402])
def test_daily_threshold_fires_at_the_exact_cent_once_and_restarts_at_utc_rollover(
    daily: DailyRuns, baseline: int,
) -> None:
    assert daily.run(NOW, models=baseline) == 0
    assert daily.row()["day_start_mtd_usd"] == baseline / 100
    assert daily.run(NOW + HOUR, models=baseline + 999) == 0
    assert daily.run(NOW + 2 * HOUR, models=baseline + 1000) == PAGING_EXIT
    assert daily.daily() == ["Models: $10.00 spent today (UTC), over the $10.00 daily warning"]
    assert daily.run(NOW + 3 * HOUR, models=baseline + 2100) == 0
    assert daily.row()["daily_reported"] is True
    tomorrow = NOW + timedelta(days=1)
    assert daily.run(tomorrow, models=baseline + 2200) == 0
    assert daily.row()["day_start_mtd_usd"] == (baseline + 2200) / 100
    assert daily.run(tomorrow + HOUR, models=baseline + 3200) == PAGING_EXIT
    if baseline == 5402:
        assert any("$86.02 of $100.00" in finding["detail"] and "It passed 80%" in finding["detail"]
                   for finding in daily.record()["findings"])


def test_first_of_month_does_not_treat_a_spike_before_the_first_read_as_baseline(daily: DailyRuns) -> None:
    january = datetime(2032, 1, 1, 1, tzinfo=timezone.utc)
    assert daily.run(january, models=1200) == PAGING_EXIT
    assert daily.row("2032-01")["day_start_mtd_usd"] == 0
    assert daily.daily() == ["Models: $12.00 spent today (UTC), over the $10.00 daily warning"]


def test_failed_daily_read_is_unknown_without_losing_baseline_or_monthly_finding(daily: DailyRuns) -> None:
    assert daily.run(NOW, models=7000) == 0
    # The error on the other line is published, but it cannot be a receipt for this crossing.
    assert daily.run(NOW + HOUR, models=8100, images=None) == 1
    assert not daily.daily()
    assert daily.run(NOW + 2 * HOUR, models=None) == 1
    assert daily.daily() == ["Models: today's spend is unknown"]
    assert not any("daily:models" in row for row in daily.record().get("rows", []))
    assert any("$81.00 of $100.00" in finding["detail"] and "It passed 80%" in finding["detail"]
               for finding in daily.record()["findings"])
    assert daily.row()["day_start_mtd_usd"] == 70
    assert daily.run(NOW + 3 * HOUR, models=8200) == PAGING_EXIT
    assert daily.daily() == ["Models: $11.00 spent today (UTC), over the $10.00 daily warning"]


def test_reenabling_daily_alert_does_not_repeat_a_published_warning(daily: DailyRuns) -> None:
    assert daily.run(NOW, models=4000) == 0
    assert daily.run(NOW + HOUR, models=5000) == PAGING_EXIT
    daily.configure(None)
    assert daily.run(NOW + 2 * HOUR, models=5100) == 0
    daily.configure()
    assert daily.run(NOW + 3 * HOUR, models=5200) == 0
    assert daily.row()["daily_reported"] is True


@pytest.mark.parametrize("damage", ["partial", "bad date", "future", "high baseline", "duplicate", "missing"])
def test_corrupt_daily_state_does_not_silently_reset_the_baseline(daily: DailyRuns, damage: str) -> None:
    assert daily.run(NOW, models=4000) == 0
    document = json.loads(daily.world.raw())
    rows = document["providers"]
    if damage == "partial":
        del rows[0]["daily_reported"]
    elif damage == "bad date":
        rows[0]["day"] = "today"
    elif damage == "future":
        rows[0]["day"], rows[0]["last_read"]["at"] = "2031-12-15", "2031-12-15T00:00:00Z"
    elif damage == "high baseline":
        rows[0]["day_start_mtd_usd"] = 60
    elif damage == "duplicate":
        rows.append(rows[0])
    else:
        del rows[0]
    stored = daily.world.put(document)
    assert daily.run(NOW + HOUR, models=5000) == 1
    assert daily.world.raw() == stored


def test_no_daily_config_keeps_the_legacy_document_shape(world: World) -> None:
    assert world.run(NOW, models=123) == ("ok", {})
    assert set(json.loads(world.raw())["providers"][0]) == {
        "key", "label", "status", "mtd_cost_usd", "budget_usd", "error", "last_read", "reported_percent",
    }


class Killed(BaseException):
    pass


@pytest.mark.parametrize("fault", [ClientError({"Error": {"Code": "SlowDown"}}, "PutObject"), Killed()])
@pytest.mark.parametrize("applied", [False, True])
@pytest.mark.parametrize("put", [1, 2, 3])
def test_a_crossing_is_never_lost_when_a_run_fails_or_is_killed_at_any_write(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, put: int, applied: bool, fault: BaseException
) -> None:
    """The writes of a crossing run are the document, the record, the mark. ``applied``: S3 stored it anyway."""
    monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
    monkeypatch.setattr(monitor, "ssm_secret", lambda name, region: f"value-of-{name}")
    (path := tmp_path / "config.yaml").write_text(json.dumps(CONFIG))
    now = datetime.now(timezone.utc)
    real, puts, dead = BaseClient._make_api_call, [], []

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if dead:
            raise fault
        puts.extend([operation] if operation == "PutObject" else [])
        faulty = operation == "PutObject" and len(puts) == put
        answer = real(client, operation, params) if applied or not faulty else None
        if faulty:
            dead.extend([True] if isinstance(fault, Killed) else [])  # a killed process writes nothing more
            raise fault
        return answer

    def run(cents: int) -> tuple[int, bool]:
        """The exit status, and whether the record now names the crossing."""
        world.bill(now, models=cents)
        code = monitor.main(["--config", str(path), "--publish"])
        record = world.s3.get_object(Bucket="example-bucket", Key="ops/checks/example-spend/latest.json")
        return code, b"It passed 80%, 100%" in record["Body"].read()

    assert run(100) == (0, False)
    with patch.object(BaseClient, "_make_api_call", call):
        world.bill(now, models=2100)
        assert monitor.main(["--config", str(path), "--publish"]) == 1
    assert len(puts) >= put
    assert praxis_spend(world.raw(now.strftime("%Y-%m")), "models", now)[0] in (1.0, 21.0)
    if (put, applied) != (3, True):  # there the record was published and the mark stored: nothing to repeat
        assert run(2100) == (PAGING_EXIT, True)
    assert run(2100) == (0, False)


@pytest.mark.parametrize("applied", [False, True])
def test_ambiguous_daily_publish_is_reconciled_before_an_error_can_replace_its_receipt(
    daily: DailyRuns, applied: bool,
) -> None:
    assert daily.run(NOW, models=4000) == 0
    real = BaseClient._make_api_call

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if operation == "PutObject" and str(params["Key"]).endswith("latest.json"):
            if applied:
                real(client, operation, params)
            raise Killed()
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", call):
        assert daily.run(NOW + HOUR, models=5000) == 1
    assert bool(daily.daily()) is applied
    assert daily.run(NOW + 2 * HOUR, models=None) == 1
    assert daily.run(NOW + 3 * HOUR, models=5100) == (0 if applied else PAGING_EXIT)
    assert daily.run(NOW + 4 * HOUR, models=5100) == 0


def test_two_runs_that_read_the_same_receipt_cannot_both_publish_the_warning(daily: DailyRuns) -> None:
    assert daily.run(NOW, models=4000) == 0
    config = SpendConfig.model_validate_json(daily.path.read_bytes())
    slow, fast = (DocumentStore(config, daily.world.s3) for _ in range(2))
    # Pause the slow process after its spend-document write, before its latest.json write.
    now = NOW + HOUR
    for store in (slow, fast):
        daily.world.bill(now, models=5000)
        measurements, _ = monitor.measure(config, store, now, "run", lambda name: f"value-of-{name}", publish=True)
        status, summary, findings = derive(measurements, tuple(item.key for item in measurements), now, now)
        assert status == "attention"
    # Identical verdicts still replace the old OK ETag with an attention ETag.
    envelope = {**daily.record(), "status": status, "summary": summary, "findings": findings}
    assert emit(envelope, bucket=config.checks_bucket, condition=fast.check_condition)
    assert emit(envelope, bucket=config.checks_bucket, condition=slow.check_condition) is None
    assert daily.run(now + HOUR, models=5000) == 0


@pytest.mark.parametrize("damage", ["denied", "malformed"])
def test_unreadable_receipt_does_not_republish_or_overwrite_a_warning(daily: DailyRuns, damage: str) -> None:
    assert daily.run(NOW, models=4000) == 0
    real = BaseClient._make_api_call

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if operation == "PutObject" and str(params["Key"]).startswith("spend/"):
            body = json.loads(cast(bytes, params["Body"]))
            if body["providers"][0].get("daily_reported"):
                raise ClientError({"Error": {"Code": "SlowDown"}}, operation)
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", call):
        assert daily.run(NOW + HOUR, models=5000) == 1
    assert daily.daily()
    document, receipt = daily.world.raw(), daily.record()
    key = "ops/checks/example-spend/latest.json"
    if damage == "malformed":
        daily.world.s3.put_object(Bucket="example-bucket", Key=key, Body=b"{}")

    def read(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if damage == "denied" and operation == "GetObject" and params["Key"] == key:
            raise ClientError({"Error": {"Code": "AccessDenied"}}, operation)
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", read):
        assert daily.run(NOW + 2 * HOUR, models=5100) == 1
    assert daily.world.raw() == document
    assert daily.record() == ({} if damage == "malformed" else receipt)
    if damage == "malformed":
        daily.world.s3.put_object(Bucket="example-bucket", Key=key, Body=json.dumps(receipt).encode())
    assert daily.run(NOW + 3 * HOUR, models=5100) == 0


def test_failed_publication_does_not_drop_crossings_at_day_or_month_rollover(daily: DailyRuns) -> None:
    december = NOW.replace(day=31)
    january = datetime(2032, 1, 1, tzinfo=timezone.utc)
    assert daily.run(december, models=4000) == 0
    real = BaseClient._make_api_call

    def call(client: BaseClient, operation: str, params: dict[str, object]) -> object:
        if operation == "PutObject" and str(params["Key"]).endswith("latest.json"):
            raise ClientError({"Error": {"Code": "SlowDown"}}, operation)
        return real(client, operation, params)

    with patch.object(BaseClient, "_make_api_call", call):
        assert daily.run(december + HOUR, models=5000) == 1
        daily.configure(11)
        assert daily.run(january, models=1200) == 1
    assert daily.run(january + timedelta(days=1), models=1300) == PAGING_EXIT
    detail, = daily.daily()
    assert "$10.00 spent 2031-12-31 (UTC), over the $10.00 daily warning" in detail
    assert "$12.00 spent 2032-01-01 (UTC), over the $11.00 daily warning" in detail
    assert daily.run(january + timedelta(days=1, hours=1), models=1300) == 0


@pytest.mark.parametrize("fault", [KeyboardInterrupt(), RuntimeError()])
def test_a_crossing_is_reported_by_the_next_run_when_the_verdict_fails_after_measuring(
    world: World, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, fault: BaseException
) -> None:
    monkeypatch.setenv(ALLOW_TEST_WRITES_ENV, "1")
    monkeypatch.setattr(monitor, "ssm_secret", lambda name, region: f"value-of-{name}")
    (path := tmp_path / "config.yaml").write_text(json.dumps(CONFIG))
    world.bill(datetime.now(timezone.utc), models=2100)

    def run() -> tuple[int, str, bool]:
        code = monitor.main(["--config", str(path), "--publish"])
        record = world.s3.get_object(Bucket="example-bucket", Key="ops/checks/example-spend/latest.json")
        body = record["Body"].read()
        return code, json.loads(body)["status"], b"It passed 80%, 100%" in body

    def broken(*_args: object) -> None:
        raise fault

    with monkeypatch.context() as patched:
        patched.setattr("nousergon_lib.run_check.derive", broken)
        code, status, named = run()
    assert (code != 0, status, named) == (True, "error", False)
    assert run() == (PAGING_EXIT, "attention", True)
    assert run() == (0, "ok", False)


@pytest.mark.parametrize(("change", "reason"), [
    ({12345678: "x"}, "top level: invalid_key"),
    ({"sources": [{12345678: "x"}]}, "sources.0: invalid_key"),
    ({"sources": {"hidden-value": 1}}, "sources: list_type"),
    ({"check_id": ["hidden-value"]}, "check_id: string_type"),
    ({"hidden-value": 1}, "extra_forbidden"),
    ({"sources": []}, "sources: too_short"),
    ({"sources": [line("models"), line("models")]}, "value_error"),
    ({"sources": [line("models", budget_usd=float("inf"))]}, "sources.0.budget_usd: finite_number"),
    ({"sources": [line("models", alert_at_percent=[])]}, "sources.0.alert_at_percent: too_short"),
    ({"sources": [line("models", daily_alert_usd=0)]}, "sources.0.daily_alert_usd: greater_than"),
    ({"sources": [line("models", daily_alert_usd=-1)]}, "sources.0.daily_alert_usd: greater_than"),
])
def test_a_refused_config_names_the_place_and_never_the_value(
    change: dict[object, object], reason: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(yaml.safe_dump({**CONFIG, **change}))
    assert monitor.main(["--config", str(path), "--publish"]) == 1
    output = "".join(capsys.readouterr())
    assert reason in output and "hidden-value" not in output and "12345678" not in output


@pytest.mark.parametrize(("text", "reason"), [
    ("a: 'hidden-value", "ScannerError at line"), ("a: 1\na: hidden-value", "DuplicateKeyError at line"),
    ("a: " + "[" * 5000, "RecursionError at"),
])
def test_a_config_that_is_not_yaml_is_refused_without_its_text(
    text: str, reason: str, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(text)
    assert monitor.main(["--config", str(path), "--publish"]) == 1
    output = "".join(capsys.readouterr())
    assert reason in output and "hidden-value" not in output
