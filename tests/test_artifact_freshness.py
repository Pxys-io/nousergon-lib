"""The registry of files that must not be missing or late: what a row may say."""

from __future__ import annotations

from datetime import date

import pytest

from nousergon_lib.artifact_freshness import (
    CADENCE_SYMBOLS,
    ArtifactSpec,
    DeadlineLocalError,
    KeyTemplateError,
    build_dependency_graph,
    parse_deadline_local,
    registry_problems,
    validate_key_template,
)

# ── Fixtures ────────────────────────────────────────────────────────────────


def _registry_row() -> dict[str, object]:
    return {
        "artifact_id": "a",
        "s3_bucket": "example-bucket",
        "s3_key_template": "x/{date}.json",
        "cadence": "weekday_sf",
        "sla_minutes_after_cron": 30,
        "severity": "warning",
        "owner_repo": "example",
        "created_at": "2026-01-01",
    }


def test_registry_problems_refuses_a_misspelled_key() -> None:
    row = _registry_row()
    assert registry_problems({"artifacts": [row]}) == []
    assert registry_problems({"artifacts": [row | {"sla_minutes_after_crom": 30}]}) == [
        "a: unknown key 'sla_minutes_after_crom'"
    ]
    assert registry_problems({"artifacts": [row | {"recovery": "operator-owned"}]}, extra_keys=["recovery"]) == []


def test_registry_problems_refuses_two_rows_with_one_id() -> None:
    assert registry_problems({"artifacts": [_registry_row(), _registry_row()]}) == [
        "duplicate artifact_id 'a' in dependency graph"
    ]


def test_registry_problems_refuses_a_liveness_anchor_that_names_no_row() -> None:
    row = _registry_row() | {"cadence": "event_driven", "liveness_via": "missing"}
    problems = registry_problems({"artifacts": [row]})
    assert len(problems) == 1
    assert "liveness_via='missing'" in problems[0]
    assert "dangling liveness anchor" in problems[0]


@pytest.mark.parametrize(
    ("trigger", "valid"),
    [
        ("cron:x", False),
        ("gha:owner/repo", False),
        ("scheduler:a/b/c", False),
        ("events:rule-a", True),
        (["scheduler:g/n", "gha:o/r/w.yml"], True),
    ],
)
def test_registry_problems_refuses_a_malformed_producer_trigger(trigger: object, valid: bool) -> None:
    problems = registry_problems({"artifacts": [_registry_row() | {"producer_trigger": trigger}]})
    assert problems == ([] if valid else ["a: malformed producer_trigger"])


def test_registry_problems_reports_every_bad_row_not_only_the_first() -> None:
    problems = registry_problems({"artifacts": [
        _registry_row() | {"cadence": "invalid"},
        _registry_row() | {"artifact_id": "b", "severity": "invalid"},
    ]})
    assert len(problems) == 2
    assert problems[0].startswith("a: ") and "cadence" in problems[0]
    assert problems[1].startswith("b: ") and "severity" in problems[1]


def _spec(**overrides) -> ArtifactSpec:
    """Build a baseline saturday_sf spec. Override fields per-test."""
    defaults = {
        "artifact_id": "test_artifact",
        "s3_bucket": "bkt",
        "s3_key_template": "path/{date}/file.json",
        "cadence": "saturday_sf",
        "sla_minutes_after_cron": 180,  # 3hr after Sat 09:00 UTC = 12:00 UTC
        "severity": "warning",
        "owner_repo": "alpha-engine-test",
        "created_at": date(2025, 1, 1),  # ancient — past any grace
    }
    defaults.update(overrides)
    return ArtifactSpec(**defaults)


# ── ArtifactSpec validation ─────────────────────────────────────────────────


class TestArtifactSpecValidation:
    """The spec's __post_init__ is the producer-side chokepoint —
    bad rows fail at registry-load time, not at probe time."""

    def test_baseline_spec_validates(self):
        s = _spec()
        assert s.cadence == "saturday_sf"

    def test_rejects_unknown_cadence(self):
        with pytest.raises(ValueError, match="not in"):
            _spec(cadence="hourly")

    def test_rejects_unknown_severity(self):
        with pytest.raises(ValueError, match="severity"):
            _spec(severity="info")

    def test_rejects_negative_sla(self):
        with pytest.raises(ValueError, match="sla_minutes_after_cron"):
            _spec(sla_minutes_after_cron=-1)

    def test_rejects_negative_grace(self):
        with pytest.raises(ValueError, match="grace_period_cycles"):
            _spec(grace_period_cycles=-1)

    def test_continuous_requires_interval(self):
        with pytest.raises(ValueError, match="interval_minutes"):
            _spec(cadence="continuous")

    def test_continuous_with_interval_validates(self):
        s = _spec(cadence="continuous", interval_minutes=15)
        assert s.interval_minutes == 15


# ── Cadence-symbol coverage sanity ──────────────────────────────────────────


def test_cadence_symbols_match_documented_set():
    """The set is closed by plan §4. Adding a symbol here without adding
    a cycle-resolution + dedup-key-label branch is the failure mode.

    ``event_driven`` (config#1718) is a first-class member: it carries a
    cycle-resolution branch (per-UTC-day label), a dedup-key label, a
    freshness-floor branch, and a check_freshness short-circuit — see
    TestEventDriven* below.

    ``sunday_sf`` (config-I2856, ModelZoo Sunday SF) is the weekly
    counterpart to ``saturday_sf`` — anchored to Sunday 09:00 UTC — and
    carries the same four branches (cycle-resolution with a ``-SUN`` label,
    dedup-key via resolve_current_cycle, the weekly stale-window, and the
    7-day cycle length)."""
    assert CADENCE_SYMBOLS == frozenset(
        {"saturday_sf", "sunday_sf", "weekday_sf", "eod_sf", "continuous", "event_driven"}
    )


# ── Continuous active-window (market-hours-only producers) ───────────────────


def _open_orders_spec(**overrides) -> ArtifactSpec:
    """A continuous, fixed-key spec modelling the executor daemon's
    ``trades/open_orders/latest.json`` snapshot — written every ~30min
    ONLY while paper-trading during the NYSE session."""
    defaults = {
        "artifact_id": "open_orders_latest",
        "s3_bucket": "bkt",
        "s3_key_template": "trades/open_orders/latest.json",
        "cadence": "continuous",
        "interval_minutes": 30,
        "sla_minutes_after_cron": 15,
        "severity": "warning",
        "owner_repo": "alpha-engine",
        "created_at": date(2025, 1, 1),
        "active_hours_utc": [14, 21],
    }
    defaults.update(overrides)
    return ArtifactSpec(**defaults)


class TestActiveWindowValidation:

    def test_active_hours_list_coerced_to_tuple(self):
        s = _open_orders_spec(active_hours_utc=[14, 21])
        assert s.active_hours_utc == (14, 21)

    def test_active_hours_on_non_continuous_raises(self):
        with pytest.raises(ValueError, match="active_hours_utc"):
            _spec(active_hours_utc=[14, 21])  # default cadence saturday_sf

    def test_active_hours_bad_bounds_raises(self):
        with pytest.raises(ValueError, match="0 <= start < end <= 24"):
            _open_orders_spec(active_hours_utc=[21, 14])

    def test_active_hours_wrong_length_raises(self):
        with pytest.raises(ValueError, match="2-tuple"):
            _open_orders_spec(active_hours_utc=[14])

    def test_active_hours_end_24_allowed(self):
        s = _open_orders_spec(active_hours_utc=[14, 24])
        assert s.active_hours_utc == (14, 24)


# ── run_calendar (the trading-day-by-default continuous fix) ──────────────────


def _daily_health_spec(**overrides) -> ArtifactSpec:
    """A continuous, fixed-key DAILY (1440) spec modelling
    ``health/daily_data.json`` — written on each weekday + Weekly Freshness SF run,
    never on Sunday. The 2026-06-28 false-positive subject."""
    defaults = {
        "artifact_id": "health_alpha_engine_data",
        "s3_bucket": "bkt",
        "s3_key_template": "health/daily_data.json",
        "cadence": "continuous",
        "interval_minutes": 1440,
        # 0, not a positive value: alpha-engine-config-I10805 measured that
        # `_freshness_floor` never consults `sla_minutes_after_cron` for this
        # shape (continuous + trading_days + interval >= 1440) — the
        # inert-SLA validator now refuses a non-zero declaration here.
        "sla_minutes_after_cron": 0,
        "severity": "warning",
        "owner_repo": "alpha-engine-data",
        "created_at": date(2025, 1, 1),
        "run_calendar": "trading_days",
    }
    defaults.update(overrides)
    return ArtifactSpec(**defaults)


class TestRunCalendarResolutionAndValidation:


    def test_market_hours_requires_active_hours(self):
        with pytest.raises(ValueError, match="market_hours.*active_hours_utc"):
            _daily_health_spec(run_calendar="market_hours")

    def test_run_calendar_on_non_continuous_raises(self):
        with pytest.raises(ValueError, match="run_calendar.*continuous"):
            _spec(run_calendar="trading_days")  # default cadence saturday_sf

    def test_invalid_run_calendar_value_raises(self):
        with pytest.raises(ValueError, match="run_calendar"):
            _daily_health_spec(run_calendar="weekly")


# ── config-I8694: a WEEKLY interval must scale the trading-day floor ──────────
#
# Before this fix, any ``interval_minutes >= 1440`` — daily OR weekly OR
# anything longer — got the SAME hardcoded one-trading-day-back floor. A
# weekly producer (interval_minutes=10080) was stale-by-construction from
# Monday of every week: its Saturday write is ~5 trading days old by
# Wednesday, well past a floor that only tolerates ~1 trading day.


def _weekly_predictor_spec(**overrides) -> ArtifactSpec:
    """Models ``predictor_self_test`` — written weekly (Saturday), checked on
    trading days. interval_minutes=10080 (7 calendar days)."""
    defaults = {
        "artifact_id": "predictor_self_test",
        "s3_bucket": "bkt",
        "s3_key_template": "predictor/self_test.json",
        "cadence": "continuous",
        "interval_minutes": 10080,
        # 0 — inert for this shape (continuous + trading_days + interval >=
        # 1440); see the matching comment on `_daily_health_spec`.
        "sla_minutes_after_cron": 0,
        "severity": "warning",
        "owner_repo": "crucible-predictor",
        "created_at": date(2025, 1, 1),
        "run_calendar": "trading_days",
    }
    defaults.update(overrides)
    return ArtifactSpec(**defaults)


# ── Phase 2: dependency DAG + root-cause localization ─────────────────────────


def _node(artifact_id: str, *, depends_on=(), severity="critical") -> ArtifactSpec:
    """A registry spec with lineage edges, for DAG tests."""
    return _spec(artifact_id=artifact_id, severity=severity, depends_on=depends_on)


class TestArtifactSpecLineageValidation:
    def test_lists_coerced_to_tuples(self):
        s = _spec(produces=["x", "y"], depends_on=["a", "b"])
        assert s.produces == ("x", "y")
        assert s.depends_on == ("a", "b")

    def test_depends_on_deduped_order_preserving(self):
        s = _spec(depends_on=["a", "b", "a", "c", "b"])
        assert s.depends_on == ("a", "b", "c")

    def test_default_edges_empty(self):
        s = _spec()
        assert s.produces == () and s.depends_on == ()

    def test_self_edge_rejected(self):
        with pytest.raises(ValueError, match="references itself"):
            _spec(artifact_id="a", depends_on=["a"])

    def test_string_instead_of_list_rejected(self):
        with pytest.raises(ValueError, match="list/tuple"):
            _spec(depends_on="a")

    def test_empty_string_edge_rejected(self):
        with pytest.raises(ValueError, match="non-empty"):
            _spec(depends_on=["a", ""])


class TestBuildDependencyGraph:
    def test_roots_and_leaves(self):
        specs = [_node("a"), _node("b", depends_on=["a"]), _node("c", depends_on=["b"])]
        g = build_dependency_graph(specs)
        assert g.roots == ("a",)
        assert g.leaves == ("c",)

    def test_dangling_edge_raises(self):
        with pytest.raises(ValueError, match="unknown artifact 'ghost'"):
            build_dependency_graph([_node("a", depends_on=["ghost"])])

    def test_cycle_raises(self):
        specs = [
            _node("a", depends_on=["c"]),
            _node("b", depends_on=["a"]),
            _node("c", depends_on=["b"]),
        ]
        with pytest.raises(ValueError, match="dependency cycle"):
            build_dependency_graph(specs)

    def test_duplicate_id_raises(self):
        with pytest.raises(ValueError, match="duplicate artifact_id"):
            build_dependency_graph([_node("a"), _node("a")])


# ── event_driven cadence (config#1718) ────────────────────────────────────────


def _event_spec(**overrides) -> ArtifactSpec:
    """An event_driven config-row spec with a proxy liveness anchor."""
    defaults = {
        "cadence": "event_driven",
        "liveness_via": "optimizer_run_report",
        # event_driven rows never self-page; grace/interval are moot.
        "grace_period_cycles": 0,
    }
    defaults.update(overrides)
    return _spec(**defaults)


class TestEventDrivenSpecValidation:
    """The event_driven ↔ liveness_via coupling is the per-spec chokepoint
    that replaces the grace_period_cycles=999 blind-spot with a contract."""

    def test_event_driven_in_cadence_symbols(self):
        assert "event_driven" in CADENCE_SYMBOLS

    def test_event_driven_requires_liveness_via(self):
        with pytest.raises(ValueError, match="requires liveness_via"):
            _spec(cadence="event_driven", liveness_via=None)

    def test_event_driven_rejects_empty_liveness_via(self):
        with pytest.raises(ValueError, match="requires liveness_via"):
            _spec(cadence="event_driven", liveness_via="")

    def test_event_driven_rejects_self_anchor(self):
        with pytest.raises(ValueError, match="references itself"):
            _spec(
                artifact_id="cfg", cadence="event_driven", liveness_via="cfg"
            )

    def test_non_event_driven_rejects_liveness_via(self):
        with pytest.raises(ValueError, match="only valid for"):
            _spec(cadence="saturday_sf", liveness_via="proxy")

    def test_valid_event_driven_spec(self):
        s = _event_spec(artifact_id="config_research_params")
        assert s.cadence == "event_driven"
        assert s.liveness_via == "optimizer_run_report"

    def test_event_driven_does_not_require_interval(self):
        # Unlike continuous, event_driven carries no interval — construction
        # must not demand one.
        s = _event_spec()
        assert s.interval_minutes is None


class TestAbsenceExpectedSpecValidation:
    """absence_expected (config-I10614): a writes-only-on-violation row
    declares never-written as its healthy state. Requires event_driven +
    liveness_via — the anchor still proves the producer runs."""

    def test_absence_expected_default_false(self):
        s = _event_spec()
        assert s.absence_expected is False

    def test_absence_expected_valid_on_event_driven_with_anchor(self):
        s = _event_spec(absence_expected=True)
        assert s.absence_expected is True

    def test_absence_expected_rejects_non_event_driven(self):
        with pytest.raises(ValueError, match="requires cadence='event_driven'"):
            _spec(cadence="saturday_sf", absence_expected=True)

    def test_absence_expected_rejects_missing_liveness_via(self):
        # cadence=event_driven without liveness_via already raises on its
        # own coupling — construct directly to isolate the absence_expected
        # message would require bypassing that check, so assert the
        # event_driven+liveness_via requirement is enforced together.
        with pytest.raises(ValueError, match="requires liveness_via"):
            _spec(
                cadence="event_driven",
                liveness_via=None,
                absence_expected=True,
            )


class TestEventDrivenLivenessAnchorReferentialIntegrity:
    """The registry-global half: build_dependency_graph enforces that every
    event_driven row's liveness_via names a real, non-event_driven anchor —
    so a dangling or chained anchor can never silently blind the fleet."""

    def test_valid_anchor_builds(self):
        specs = [
            _node("optimizer_run_report"),
            _event_spec(artifact_id="cfg", liveness_via="optimizer_run_report"),
        ]
        g = build_dependency_graph(specs)
        assert "cfg" in g.depends_on

    def test_dangling_anchor_raises(self):
        specs = [_event_spec(artifact_id="cfg", liveness_via="ghost")]
        with pytest.raises(ValueError, match="dangling liveness anchor"):
            build_dependency_graph(specs)

    def test_anchor_that_is_itself_event_driven_raises(self):
        specs = [
            _event_spec(artifact_id="proxy", liveness_via="cfg"),
            _event_spec(artifact_id="cfg", liveness_via="proxy"),
        ]
        with pytest.raises(ValueError, match="itself event_driven"):
            build_dependency_graph(specs)


# ══════════════════════════════════════════════════════════════════════════
# A truncated LIST is a probe failure, not a verdict
# (alpha-engine-config-I7617)
# ══════════════════════════════════════════════════════════════════════════
#
# S3 lists keys in LEXICAL order and every prefix this scan is pointed at is
# date-templated, so the objects a truncated scan stops short of are precisely
# the most recent ones. That makes truncation the opposite of a graceful
# degradation: the function does not return "roughly the newest", it returns a
# specifically-stale key and calls it the freshest, and it gets wronger every
# day the prefix grows.
#
# Measured 2026-08-18: `market_data/weekly/` crossed the old 8-page/8000-object
# cap at 8208 objects. The scan stopped 208 short and named
# `.../2026-08-13/short_interest.json` the freshest instance while
# `.../2026-08-14/short_interest.json` — written 2026-08-15T09:49Z, two days
# newer and NEWER THAN THE FRESHNESS FLOOR — sat just past the cut. Five
# registry rows share that prefix and every one of them paged CRITICAL for an
# artifact that was fresh.


# ══════════════════════════════════════════════════════════════════════════
# One LIST per prefix per sweep (alpha-engine-config-I9206)
# ══════════════════════════════════════════════════════════════════════════
#
# The live registry's 185 specs do not have 185 distinct prefixes — dozens
# share `research/`, `backtest/`, `predictor/` and differ only in the key
# SUFFIX, so every spec re-paginated the whole shared prefix. Measured
# 2026-09-06 against the live registry: LIST time summed per spec 106.7 s,
# summed once per distinct (bucket, prefix) 9.7 s. The freshness-monitor
# Lambda's daily 12:00 UTC run grew from 71 s (2026-08-22) into its 120 s
# timeout every day from 2026-09-01, firing two CloudWatch alarms a day.
#
# The cache holds the RAW LISTING, never a verdict: suffix filtering, the
# freshness floor and the classification all still run per spec, so a shared
# listing changes the cost and nothing else. These tests pin that — including
# for the two outcomes it would be easiest to get wrong by caching a verdict
# instead: a truncated scan and a LIST that 403s.


# ── The producer-chosen ``*`` segment (alpha-engine-config-I10200) ───────────
#
# `crucible-predictor` rescoped `predictor/diagnostics/oos_rows/…` by a model-
# FAMILY segment under alpha-engine-config-I9378 so a parallel zoo spec could
# not overwrite the champion's diagnostic. The registry had no way to say
# "one producer-chosen segment here": `{model_version}` resolved nowhere, and
# the flat template made the freshness monitor page CRITICAL daily
# (sla_violated_by_minutes 5771 at the 2026-09-12T12:00Z sweep) for an
# artifact that had existed since 2026-09-05.
#
# These tests pin the whole grammar, including the forms that must be
# REJECTED — a wildcard that can match a directory, or two of them, is a row
# that stops naming an artifact, and the three resolvers in this cascade must
# agree about that independently.

_OOS_DATED = "predictor/diagnostics/oos_rows/*/{date}.parquet"
class TestKeyTemplateGrammar:
    """The template grammar, independent of S3."""


    @pytest.mark.parametrize(
        "template",
        [
            "a/**/b.json",          # the habitual form
            "a/*/b/*/c.json",       # two producer-chosen segments
            "a/v*/b.json",          # partial segment
            "a/b/*",                # trailing wildcard = a directory
            "a/b/*.parquet",        # partial + terminal
            "*/a/b.json",           # partial? no — whole segment, but see below
        ],
    )
    def test_illegal_wildcard_forms_are_rejected(self, template):
        if template == "*/a/b.json":
            # A leading whole-segment wildcard is LEGAL grammar; it is only
            # useless (its listable prefix is empty, so it lists the bucket).
            validate_key_template(template)
            return
        with pytest.raises(KeyTemplateError):
            validate_key_template(template)


    def test_templates_without_a_wildcard_are_always_valid(self):
        validate_key_template("path/{date}/file.json")
        validate_key_template("health/predictor_inference.json")

    def test_spec_construction_rejects_an_illegal_template(self):
        """A row that cannot be resolved must never reach the sweep and
        quietly become a verdict."""
        with pytest.raises(KeyTemplateError):
            _spec(s3_key_template="predictor/diagnostics/oos_rows/*")
        with pytest.raises(KeyTemplateError):
            _spec(
                s3_key_template=_OOS_DATED,
                recovery_key_template="a/*/b/*/c.parquet",
            )


# ── deadline_local — wall-clock local deadlines (alpha-engine-config-I10805/I10829) ─


class TestParseDeadlineLocal:

    def test_valid_grammar(self):
        hhmm, tz = parse_deadline_local("08:30 America/New_York")
        assert hhmm.hour == 8 and hhmm.minute == 30
        assert tz.key == "America/New_York"

    def test_missing_zone_raises(self):
        with pytest.raises(DeadlineLocalError, match="HH:MM"):
            parse_deadline_local("08:30")

    def test_compact_time_rejected(self):
        # time.fromisoformat accepts "0830"; the grammar does not — an
        # accepted compact form would silently diverge from the documented
        # "<HH:MM> <IANA zone>" spelling.
        with pytest.raises(DeadlineLocalError, match="malformed time"):
            parse_deadline_local("0830 America/New_York")

    def test_seconds_rejected(self):
        # The strict HH:MM regex rejects the seconds field before it ever
        # reaches `time.fromisoformat` — a seconds/offset-carrying string is
        # simply not the grammar's "HH:MM" shape.
        with pytest.raises(DeadlineLocalError, match="malformed time"):
            parse_deadline_local("08:30:00 America/New_York")

    def test_utc_offset_rejected(self):
        # An offset would silently re-fix the deadline to one UTC instant —
        # exactly the defect this field exists to remove. Also caught by the
        # strict HH:MM regex, before `time.fromisoformat` is even called.
        with pytest.raises(DeadlineLocalError, match="malformed time"):
            parse_deadline_local("08:30+00:00 America/New_York")

    def test_unknown_zone_raises(self):
        with pytest.raises(DeadlineLocalError, match="unknown zone"):
            parse_deadline_local("08:30 Mars/Olympus_Mons")

    def test_bad_hour_raises(self):
        with pytest.raises(DeadlineLocalError):
            parse_deadline_local("24:00 America/New_York")

    def test_empty_raises(self):
        with pytest.raises(DeadlineLocalError):
            parse_deadline_local("")

    def test_none_raises(self):
        with pytest.raises(DeadlineLocalError):
            parse_deadline_local(None)  # type: ignore[arg-type]


def _preopen_spec(**overrides) -> ArtifactSpec:
    """Models a `crucible_trader_preopen_*` row: continuous, daily,
    trading-day-gated, with a wall-clock local pre-open deadline
    (alpha-engine-config-I10805)."""
    defaults = {
        "artifact_id": "crucible_trader_preopen_signal",
        "s3_bucket": "bkt",
        "s3_key_template": "trader/preopen/latest.json",
        "cadence": "continuous",
        "interval_minutes": 1440,
        "sla_minutes_after_cron": 0,  # inert for this shape — see validator
        "severity": "critical",
        "owner_repo": "crucible-executor",
        "created_at": date(2025, 1, 1),
        "run_calendar": "trading_days",
        "deadline_local": "08:30 America/New_York",
    }
    defaults.update(overrides)
    return ArtifactSpec(**defaults)


class TestDeadlineLocalOnArtifactSpec:

    def test_malformed_grammar_raises_at_construction(self):
        with pytest.raises(DeadlineLocalError):
            _preopen_spec(deadline_local="8:30am America/New_York")

    def test_none_is_valid_and_unchanged_behavior(self):
        spec = _preopen_spec(deadline_local=None)
        assert spec.deadline_local is None


# ── Inert sla_minutes_after_cron validator (alpha-engine-config-I10805) ─────


class TestInertSlaMinutesValidator:
    """continuous + trading_days-or-market_hours + interval_minutes>=1440
    resolves to a trading-day floor that never reads sla_minutes_after_cron —
    a non-zero declaration there is refused at construction."""

    def test_nonzero_sla_on_daily_trading_days_continuous_raises(self):
        with pytest.raises(ValueError, match="inert"):
            _daily_health_spec(sla_minutes_after_cron=60)

    def test_zero_sla_on_daily_trading_days_continuous_is_valid(self):
        spec = _daily_health_spec(sla_minutes_after_cron=0)
        assert spec.sla_minutes_after_cron == 0

    def test_nonzero_sla_on_weekly_trading_days_continuous_raises(self):
        with pytest.raises(ValueError, match="inert"):
            _weekly_predictor_spec(sla_minutes_after_cron=15)

    def test_nonzero_sla_on_sub_daily_continuous_is_valid(self):
        # interval_minutes < 1440 uses the rolling wall-clock floor, which
        # DOES consult sla_minutes_after_cron — not inert.
        spec = _open_orders_spec(sla_minutes_after_cron=15)
        assert spec.sla_minutes_after_cron == 15

    def test_nonzero_sla_on_all_days_continuous_is_valid(self):
        # all_days uses the wall-clock now - (interval + sla) floor
        # regardless of interval length — sla_minutes_after_cron is live.
        spec = _daily_health_spec(run_calendar="all_days", sla_minutes_after_cron=60)
        assert spec.sla_minutes_after_cron == 60

    def test_nonzero_sla_on_non_continuous_cadence_is_valid(self):
        # weekday_sf / eod_sf / saturday_sf all consult sla_minutes_after_cron
        # via their own floor arithmetic — only the continuous trading-day
        # daily-or-longer shape is inert.
        spec = _spec(cadence="weekday_sf", sla_minutes_after_cron=60)
        assert spec.sla_minutes_after_cron == 60

    def test_market_hours_daily_interval_also_refused(self):
        with pytest.raises(ValueError, match="inert"):
            _open_orders_spec(interval_minutes=1440, sla_minutes_after_cron=30)
