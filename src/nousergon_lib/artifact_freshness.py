"""The registry of artifacts whose absence is a fault: its rows, its grammar and its check.

:func:`registry_problems` checks a whole registry document. :class:`ArtifactSpec` is one row,
:func:`validate_key_template` the grammar of its key, :func:`parse_deadline_local` that of its deadline, and
:func:`build_dependency_graph` refuses a graph with a hole or a cycle.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, fields
from datetime import date
from datetime import time as dt_time
from typing import Any, Final, Literal, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# ── Cadence symbols ──────────────────────────────────────────────────────────
# The registry uses a closed set of cadence symbols
# rather than free-form cron strings. The symbols encode the cron
# expression AND the calendar-awareness rule. New symbols added here
# require a cycle-resolution rule in ``resolve_current_cycle``.
CadenceSymbol = Literal[
    "saturday_sf", "sunday_sf", "weekday_sf", "eod_sf", "continuous", "event_driven"
]

CADENCE_SYMBOLS: Final[frozenset[str]] = frozenset(
    {"saturday_sf", "sunday_sf", "weekday_sf", "eod_sf", "continuous", "event_driven"}
)

# ``event_driven`` is the cadence for artifacts written ONLY when a gated
# producer decides to write (an optimizer that clears its ``_MIN_SAMPLES``
# floor, a one-way latch, a challenger that beats its champion). Their
# ABSENCE is correct, so they must NEVER self-page on age — the historical
# workaround was ``grace_period_cycles: 999`` (a magic number that
# permanently BLINDS the row: a row that never alerts on age also loses all
# liveness signal, so a genuinely-dead producer is indistinguishable from
# one that correctly declined to write). ``event_driven`` replaces that
# whack-a-mole with an explicit, validator-enforced contract: the row's
# own freshness short-circuits to ``fresh`` (never stale/missing on age),
# and its producer-liveness is DELEGATED to an independent, separately
# freshness-monitored proxy named by ``ArtifactSpec.liveness_via`` (e.g. an
# unconditional per-run report the producer stage always writes). The
# proxy going stale is what pages — so liveness is never silently lost, it
# is relocated to a signal that CAN go stale. ``build_dependency_graph``
# enforces that every ``event_driven`` row names a real, non-``event_driven``
# anchor (so liveness can never chain into another never-paging row).


# ── Run-calendar symbols ─────────────────────────────────────────────────────
# The producer's actual run calendar — the single source of truth for a
# ``continuous`` artifact's calendar-awareness, defaulting new specs to trading
# days unless justified otherwise; it controls the idle gate AND freshness floor:
#
# - ``trading_days`` — producer runs only on NYSE session days (the
#   DEFAULT-by-principle for new continuous specs). Non-trading days
#   short-circuit to ``fresh``; on trading days the floor is computed in
#   TRADING-DAY terms so the weekend/holiday gap before a session is not
#   counted against the producer (kills the Monday-morning false positive
#   that ``active_trading_days_only`` alone left unfixed).
# - ``all_days`` — producer genuinely runs every calendar day (the
#   DOCUMENTED exception, e.g. a 7-day GHA cron or the 24/7 self-monitor
#   heartbeat). Wall-clock floor ``now - (interval + sla)``. Each use must
#   be justified — it is wrong for any producer that skips weekends.
# - ``market_hours`` — producer runs only within the NYSE session window on
#   session days; requires ``active_hours_utc``. Idle outside the window
#   (overnight / weekends / holidays) AND for one ``interval + sla`` after
#   the window opens, where the rolling floor still reaches back before the
#   window existed. Past that, the rolling floor applies so
#   a mid-session death is still caught.
RunCalendarSymbol = Literal["trading_days", "all_days", "market_hours"]

RUN_CALENDAR_SYMBOLS: Final[frozenset[str]] = frozenset(
    {"trading_days", "all_days", "market_hours"}
)


# ── Wall-clock local deadlines ────────
#
# `sla_minutes_after_cron` is a fixed-UTC-minutes offset from a cadence
# anchor. For a cadence that is a real deadline in somebody's local business
# day (pre-open, end-of-day), that offset is wrong twice a year across DST.
# `deadline_local` is the fix, and it is deliberately NOT a variant of the
# SLA-minutes arithmetic: the deadline is resolved by
# ``datetime.combine(local_day, HH:MM, tzinfo=ZoneInfo(zone)).astimezone(utc)``
# on the row's OWN local calendar day, so the UTC instant it lands on moves
# with the zone's offset (12:30 UTC under EDT, 13:30 UTC under EST for
# ``08:30 America/New_York``) with no per-season maintenance and no second
# constant to keep in step.
#
# A first-class :class:`ArtifactSpec` field applied by :func:`check_freshness`
# ensures every caller inherits the re-grade without remembering a second call.
_DEADLINE_LOCAL_HELP: Final[str] = (
    "expected '<HH:MM> <IANA zone>', e.g. '08:30 America/New_York'"
)
_HHMM_RE: Final[re.Pattern[str]] = re.compile(r"([01]\d|2[0-3]):[0-5]\d\Z")


class DeadlineLocalError(ValueError):
    """``ArtifactSpec.deadline_local`` does not match the grammar.

    Raised at spec construction — the same fail-loud shape as
    :func:`validate_key_template` — rather than degraded to "no deadline" at
    the registry loader. Now that ``deadline_local`` is a first-class
    ``ArtifactSpec`` field, spec construction is the one chokepoint every
    caller shares; a loader that constructs specs from untrusted rows (e.g. a
    YAML registry) is the place to catch this and skip/log the offending row,
    not this parser.
    """


def parse_deadline_local(value: str) -> tuple[dt_time, ZoneInfo]:
    """Parse a ``deadline_local`` value into ``(time, tzinfo)``.

    Grammar: ``"<HH:MM> <IANA zone>"`` — strict zero-padded 24h ``HH:MM``
    (``time.fromisoformat`` alone also accepts the compact ``0830``, a
    seconds field, and a trailing UTC offset; an offset in particular would
    silently re-fix the deadline to one UTC instant, which is the whole
    defect this field exists to remove — so those shapes are rejected here
    even though the stdlib parser would accept them) and a zone
    :mod:`zoneinfo` can resolve.

    Raises :class:`DeadlineLocalError` for any malformed shape. See the
    class docstring for why this raises rather than degrading.
    """
    if not isinstance(value, str) or not value.strip():  # pyright: ignore[reportUnnecessaryIsInstance]  # runtime guard: YAML hands us anything
        raise DeadlineLocalError(
            f"deadline_local={value!r} — {_DEADLINE_LOCAL_HELP}"
        )
    parts = value.strip().split()
    if len(parts) != 2:
        raise DeadlineLocalError(
            f"deadline_local={value!r} — {_DEADLINE_LOCAL_HELP}"
        )
    hhmm, zone = parts
    if not _HHMM_RE.match(hhmm):
        # Rejects a seconds field, a UTC offset, and the compact `0830` form
        # in one shot — `_HHMM_RE` is anchored to fully match exactly
        # `HH:MM`, so anything `time.fromisoformat` would additionally
        # accept (all three of the above) never reaches it.
        raise DeadlineLocalError(
            f"deadline_local={value!r} carries a malformed time {hhmm!r} — "
            f"{_DEADLINE_LOCAL_HELP}"
        )
    parsed = dt_time.fromisoformat(hhmm)
    try:
        tz = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError) as err:
        raise DeadlineLocalError(
            f"deadline_local={value!r} carries an unknown zone {zone!r} — "
            f"{_DEADLINE_LOCAL_HELP}"
        ) from err
    return parsed, tz


# ── Spec ────────────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class ArtifactSpec:
    """One row of the ``ARTIFACT_REGISTRY.yaml`` registry.

    Attributes:
        artifact_id: Stable string identifier, unique across the
            registry. Used as the dedup-key prefix.
        s3_bucket: Bucket holding the artifact (typically
            ``example-research-bucket``).
        s3_key_template: Key with optional ``{date}`` / ``{trading_day}``
            placeholders. Resolved per-cycle via :func:`_format_key`.
        cadence: Cron-cadence symbol — one of :data:`CADENCE_SYMBOLS`.
        sla_minutes_after_cron: Grace window in minutes after the
            cycle's cron tick during which the artifact's absence is
            still acceptable. Past this window, ``check_freshness``
            classifies the artifact ``missing``.
        severity: Routed to :func:`nousergon_lib.alerts.publish` on
            a miss. One of ``"warning"`` / ``"critical"``.
        owner_repo: Producing repo identifier — used by the dashboard
            for grouping and by the CI-guard cascade.
        created_at: Date the spec was added to the registry. Drives
            the ``grace_period_cycles`` short-circuit.
        grace_period_cycles: Number of cadence cycles after
            ``created_at`` during which the check returns
            ``state="grace_period"`` regardless of artifact presence.
            Default ``2``.
        recovery_key_template: Optional alternate key checked when the
            canonical key is missing / stale, allowing recovery-run substitution.
            ``None`` disables substitution.
        calendar_aware: When ``True`` (the institutional default for
            weekday-keyed cadences), NYSE-holiday cycles short-circuit
            to ``state="fresh"`` regardless of artifact presence —
            the cron is expected to not have fired. Default ``True``.
        interval_minutes: Required only for ``cadence="continuous"``;
            defines the cycle window length. Ignored otherwise.
        run_calendar: ``continuous``-only. The producer's actual run
            calendar — one of :data:`RUN_CALENDAR_SYMBOLS`
            (``trading_days`` / ``all_days`` / ``market_hours``). The
            single source of truth for a continuous artifact's
            calendar-awareness: it drives BOTH the idle short-circuit and
            the freshness floor (see :func:`_resolve_run_calendar` for the
            resolution precedence and :func:`_freshness_floor` for the
            floor it selects). ``None`` ⇒ resolved from ``active_hours_utc``
            (set ⇒ ``market_hours``) for backward-compatibility, else
            ``all_days``; new continuous specs should set this explicitly
            and default to ``trading_days``.
        active_hours_utc: ``continuous``-only ``(start, end)`` UTC-hour
            bounds — REQUIRED when ``run_calendar="market_hours"`` (the
            session window). When set, the check short-circuits to
            ``state="fresh"`` outside ``[start, end)`` UTC — the producer
            is idle by design (e.g. the executor daemon writing
            ``open_orders`` only during the NYSE session) — and for the
            first ``interval_minutes + sla_minutes_after_cron`` minutes
            AFTER ``start``, during which the recency floor still precedes
            the window opening and no compliant producer could satisfy it.
            Past that point the normal recency floor
            applies, so a producer that never starts, or dies mid-window,
            is still caught.
        produces: Optional lineage edge — the ``artifact_id``s this
            artifact's producer *stage* also emits. Advisory metadata for
            the dashboard/stage grouping; the DAG walk keys off
            ``depends_on``. Default ``()`` (declared none).
        depends_on: Optional lineage edges — the ``artifact_id``s this
            artifact's producer READS to produce it (artifact → upstream
            artifact). Turns the flat registry into a DAG.
            An empty ``depends_on`` marks a DAG *root*. Default ``()``.
        liveness_via: REQUIRED for ``cadence="event_driven"``, forbidden
            otherwise. The ``artifact_id`` of the independent, separately
            freshness-monitored proxy that carries this row's
            producer-liveness (an unconditional per-run report the producer
            stage always writes, regardless of whether it applied a change).
            The event-driven row itself short-circuits to ``fresh`` (its
            absence is correct), so its liveness rides this anchor: the
            anchor going stale is what pages. :func:`build_dependency_graph`
            enforces that the target exists and is NOT itself
            ``event_driven`` (liveness cannot chain into another
            never-paging row). ``None`` for every non-event-driven cadence.
        absence_expected: REQUIRES ``cadence="event_driven"`` + a
            ``liveness_via`` anchor. Declares that this key is written only
            when some condition fires (e.g. a violation) — never-written is
            the HEALTHY state, not a producer gap, so the never-written probe
            skips rows carrying this flag; the anchor still
            proves the producer runs. Default ``False`` — a plain
            ``event_driven`` row without this flag remains eligible for the
            never-written probe.
        deadline_local: Optional wall-clock local deadline, grammar
            ``"<HH:MM> <IANA zone>"`` (e.g. ``"08:30 America/New_York"``),
            parsed by :func:`parse_deadline_local` and applied by
            :func:`check_freshness` (via :func:`apply_local_deadline`) on
            the row's own local calendar day. Use it for any row whose real
            deadline is a local-business-day wall-clock time rather than a
            fixed UTC offset from the cadence's cron tick — the same class
            of DST bug ``_WEEKDAY_SF_CRON_LOCAL`` / ``_EOD_SF_ANCHOR_LOCAL``
            fix for the cadence anchor itself, one layer up. ``None`` (the
            default) means "no local deadline" — the row's ``cadence`` /
            ``sla_minutes_after_cron`` floor is the only verdict, matching
            every row that predates this field. Malformed grammar raises
            :class:`DeadlineLocalError` at construction (fail loud, like
            :func:`validate_key_template`).
    """

    artifact_id: str
    s3_bucket: str
    s3_key_template: str
    cadence: CadenceSymbol
    sla_minutes_after_cron: int
    severity: Literal["warning", "critical"]
    owner_repo: str
    created_at: date
    grace_period_cycles: int = 2
    recovery_key_template: str | None = None
    calendar_aware: bool = True
    interval_minutes: int | None = None
    run_calendar: RunCalendarSymbol | None = None
    active_hours_utc: tuple[int, int] | None = None
    produces: tuple[str, ...] = ()
    depends_on: tuple[str, ...] = ()
    liveness_via: str | None = None
    absence_expected: bool = False
    deadline_local: str | None = None

    def __post_init__(self) -> None:
        if self.cadence not in CADENCE_SYMBOLS:
            raise ValueError(
                f"ArtifactSpec.cadence={self.cadence!r} not in "
                f"{sorted(CADENCE_SYMBOLS)}"
            )
        self._validate_liveness_via()
        if self.severity not in ("warning", "critical"):
            raise ValueError(
                f"ArtifactSpec.severity={self.severity!r} must be "
                "'warning' or 'critical'"
            )
        if self.sla_minutes_after_cron < 0:
            raise ValueError(
                f"ArtifactSpec.sla_minutes_after_cron must be >= 0, "
                f"got {self.sla_minutes_after_cron}"
            )
        if self.grace_period_cycles < 0:
            raise ValueError(
                f"ArtifactSpec.grace_period_cycles must be >= 0, "
                f"got {self.grace_period_cycles}"
            )
        if self.cadence == "continuous":
            if self.interval_minutes is None or self.interval_minutes <= 0:
                raise ValueError(
                    "ArtifactSpec.cadence='continuous' requires "
                    "interval_minutes > 0"
                )
        self._validate_active_window()
        self._validate_lineage()
        # An unresolvable wildcard shape is
        # rejected at spec construction, not at probe time. A row that cannot
        # be resolved must never reach the sweep and quietly become a verdict.
        validate_key_template(self.s3_key_template)
        if self.recovery_key_template is not None:
            validate_key_template(self.recovery_key_template)
        self._validate_absence_expected()
        self._validate_deadline_local()
        self._validate_inert_sla_minutes()

    def _validate_deadline_local(self) -> None:
        """Reject malformed ``deadline_local`` grammar at construction —
        raises :class:`DeadlineLocalError` (a :class:`ValueError` subclass)
        via :func:`parse_deadline_local`. ``None`` (unset) is always valid.
        """
        if self.deadline_local is not None:
            parse_deadline_local(self.deadline_local)

    def _validate_inert_sla_minutes(self) -> None:
        """Refuse a declared ``sla_minutes_after_cron`` on a cadence shape
        whose :func:`_freshness_floor` never consults it.

        For
        ``cadence="continuous"`` + a resolved ``run_calendar`` of
        ``"trading_days"``/``"market_hours"`` + ``interval_minutes >= 1440``,
        ``_freshness_floor`` returns a trading-day-counted floor
        (``subtract_trading_days(last_closed_trading_day(now),
        ceil(interval_minutes / 1440))``) and never reads
        ``sla_minutes_after_cron`` at all — a row declaring a non-zero value
        there is declaring something the engine silently ignores. ``0`` is
        the "no SLA" spelling and stays legal (it is what every row of this
        shape declares today); any other value is refused so the typo is
        caught at spec construction instead of grading against a floor the
        author never sees.
        """
        if self.cadence != "continuous" or self.interval_minutes is None:
            return
        if _resolve_run_calendar(self) == "all_days":
            return
        if self.interval_minutes < 1440:
            return
        if self.sla_minutes_after_cron != 0:
            raise ValueError(
                f"ArtifactSpec.sla_minutes_after_cron="
                f"{self.sla_minutes_after_cron} is inert for "
                f"{self.artifact_id!r}: cadence='continuous' + "
                f"run_calendar={_resolve_run_calendar(self)!r} + "
                f"interval_minutes={self.interval_minutes} (>= 1440) "
                "resolves to a trading-day freshness floor that never "
                "consults sla_minutes_after_cron (alpha-engine-config-"
                "I10805) — declare 0, or use deadline_local for a real "
                "wall-clock deadline"
            )

    def _validate_absence_expected(self) -> None:
        """Validate the ``absence_expected`` ↔ ``event_driven`` coupling.

        ``absence_expected`` declares that never-written is this row's
        healthy state (it writes only when some condition fires), so it is
        meaningless outside ``cadence="event_driven"`` and requires the
        ``liveness_via`` anchor that already proves the producer runs — a
        row cannot be exempted from the never-written probe while its
        producer's liveness goes unverified.
        """
        if self.absence_expected and (
            self.cadence != "event_driven" or not self.liveness_via
        ):
            raise ValueError(
                f"ArtifactSpec.absence_expected=True ({self.artifact_id!r}) "
                "requires cadence='event_driven' and a liveness_via anchor — "
                "absence_expected is meaningless without both"
            )

    def _validate_liveness_via(self) -> None:
        """Validate the ``event_driven`` ↔ ``liveness_via`` coupling.

        Per-spec half of the invariant: an ``event_driven`` row MUST name a
        liveness anchor (else it is silently blind — the exact
        ``grace_period_cycles: 999`` failure this cadence replaces), and no
        other cadence may carry one (it would be meaningless — those rows
        self-page on their own age). The *referential* half (the anchor
        exists and is itself non-``event_driven``) is registry-global, so it
        is enforced in :func:`build_dependency_graph`, not here — a single
        spec cannot see its siblings.
        """
        if self.cadence == "event_driven":
            if not self.liveness_via or not isinstance(self.liveness_via, str):  # pyright: ignore[reportUnnecessaryIsInstance]  # runtime guard: YAML hands us anything
                raise ValueError(
                    f"ArtifactSpec.cadence='event_driven' ({self.artifact_id!r}) "
                    "requires liveness_via=<anchor artifact_id> — an "
                    "event_driven row without a liveness anchor is silently "
                    "blind (the grace_period_cycles=999 failure this cadence "
                    "exists to replace)"
                )
            if self.liveness_via == self.artifact_id:
                raise ValueError(
                    f"ArtifactSpec.liveness_via for {self.artifact_id!r} "
                    "references itself — an event_driven row cannot be its "
                    "own liveness anchor"
                )
        elif self.liveness_via is not None:
            raise ValueError(
                f"ArtifactSpec.liveness_via is only valid for "
                f"cadence='event_driven' (got cadence={self.cadence!r} on "
                f"{self.artifact_id!r})"
            )

    def _validate_lineage(self) -> None:
        """Validate (and normalize) the ``produces`` / ``depends_on`` DAG edges.

        Both arrive from YAML as lists; coerce each to a tuple of unique,
        order-preserving, non-empty ``artifact_id`` strings on the frozen
        dataclass so the spec stays hashable and the edges are total.
        Referential integrity (every ``depends_on`` id exists in the
        registry) and acyclicity are *registry-global* properties, so they
        are enforced by :func:`build_dependency_graph`, not here — a single
        spec cannot see its siblings.
        """
        for attr in ("produces", "depends_on"):
            raw: object = getattr(self, attr)
            if isinstance(raw, str) or not isinstance(raw, (list, tuple)):
                raise ValueError(
                    f"ArtifactSpec.{attr} must be a list/tuple of artifact_id "
                    f"strings, got {raw!r}"
                )
            seen: set[str] = set()
            edges: list[str] = []
            for item in cast("list[object] | tuple[object, ...]", raw):
                if not isinstance(item, str) or not item:
                    raise ValueError(
                        f"ArtifactSpec.{attr} entries must be non-empty "
                        f"strings, got {item!r}"
                    )
                if item == self.artifact_id and attr == "depends_on":
                    raise ValueError(
                        f"ArtifactSpec.depends_on for {self.artifact_id!r} "
                        f"references itself — a self-edge is a 1-cycle"
                    )
                if item not in seen:
                    seen.add(item)
                    edges.append(item)
            object.__setattr__(self, attr, tuple(edges))

    def _validate_active_window(self) -> None:
        """Validate (and normalize) the continuous calendar fields.

        ``run_calendar`` and the (deprecated) active-window bounds are all
        ``continuous``-only — the SF cadences carry their own calendar gate.
        ``active_hours_utc`` arrives from YAML as a list; coerce it to a
        ``(start, end)`` int tuple on the frozen dataclass so downstream
        comparisons are total.
        """
        if self.run_calendar is not None:
            if self.run_calendar not in RUN_CALENDAR_SYMBOLS:
                raise ValueError(
                    f"ArtifactSpec.run_calendar={self.run_calendar!r} not in "
                    f"{sorted(RUN_CALENDAR_SYMBOLS)}"
                )
            if self.cadence != "continuous":
                raise ValueError(
                    "ArtifactSpec.run_calendar is only valid for "
                    f"cadence='continuous' (got cadence={self.cadence!r})"
                )
        # market_hours requires the session-window bounds; resolve the
        # effective calendar (explicit field OR legacy-boolean fallback) so
        # the requirement holds however it was declared.
        if _resolve_run_calendar(self) == "market_hours" and (
            self.active_hours_utc is None
        ):
            raise ValueError(
                "ArtifactSpec.run_calendar='market_hours' requires "
                "active_hours_utc=(start, end)"
            )
        if self.active_hours_utc is None:
            return
        if self.cadence != "continuous":
            raise ValueError(
                "ArtifactSpec.active_hours_utc is only valid for "
                f"cadence='continuous' (got cadence={self.cadence!r})"
            )
        if not isinstance(self.active_hours_utc, (list, tuple)):  # pyright: ignore[reportUnnecessaryIsInstance]  # runtime guard: YAML hands us anything
            raise ValueError(
                "ArtifactSpec.active_hours_utc must be a (start, end) pair, "
                f"got {self.active_hours_utc!r}"
            )
        hours = tuple(self.active_hours_utc)
        if len(hours) != 2 or not all(isinstance(h, int) for h in hours):  # pyright: ignore[reportUnnecessaryIsInstance]  # runtime guard: YAML hands us anything
            raise ValueError(
                "ArtifactSpec.active_hours_utc must be a 2-tuple of ints, "
                f"got {self.active_hours_utc!r}"
            )
        start, end = hours
        if not (0 <= start < end <= 24):
            raise ValueError(
                "ArtifactSpec.active_hours_utc must satisfy "
                f"0 <= start < end <= 24, got {self.active_hours_utc!r}"
            )
        object.__setattr__(self, "active_hours_utc", (start, end))


# ── The producer-chosen segment: one literal ``*`` path segment ─────────────
#
# Some producers scope a key by a segment whose VALUE they choose at write
# time and no consumer can derive. The live instance is the predictor's OOS
# diagnostic: ``predictor/diagnostics/oos_rows/{model_version}/{date}.parquet``
# where ``model_version`` is the model FAMILY the
# producer trained, chosen so a parallel zoo spec cannot overwrite the
# champion's diagnostic. The registry cannot resolve that value — and a fourth
# ``{placeholder}`` would have had to, so the registry declares the segment's
# EXISTENCE instead of its value:
#
#     predictor/diagnostics/oos_rows/*/{date}.parquet
#     predictor/diagnostics/oos_rows/*/latest.parquet
#
# A single literal ``*`` occupying one whole path segment means "exactly one
# producer-chosen segment here". Resolution is prefix-plus-shape: LIST the
# fixed prefix before the ``*``, then keep the objects whose key MATCHES the
# template's shape, and the freshness verdict is taken over the newest
# survivor — the same recency model every date-templated row already uses, one
# segment wider. Zero matches is ``missing``, loud, and NEVER a fallback to
# the unscoped key: falling back would resurrect the overwrite hazard.
#
# Nothing here knows what a predictor is. The mechanism is the registry's, and
# the next producer to scope a key the same way declares it the same way.
WILDCARD_SEGMENT: Final[str] = "*"


class KeyTemplateError(ValueError):
    """An ``s3_key_template`` whose wildcard use cannot be resolved."""


def validate_key_template(template: str) -> None:
    """Raise :class:`KeyTemplateError` unless ``template``'s wildcard use is
    resolvable.

    The rules are deliberately narrow, because every relaxation is a shape the
    three resolvers (this module, the stage-output sweep,
    and the registry validator) would each have to agree
    about independently:

    * **At most one** ``*``. Two producer-chosen segments in one key is a
      cardinality this mechanism does not claim to express, and a template
      that silently matched a cross-product of them would report the newest
      object of a set nobody declared.
    * ``*`` **occupies a whole segment.** ``oos_rows/*/latest.parquet`` is
      legal; ``oos_rows/v*/latest.parquet`` and ``oos_rows/*.parquet`` are
      not — a partial-segment glob makes the fixed prefix and the shape match
      disagree about where the producer's choice begins.
    * ``*`` **is never the last segment.** A trailing wildcard matches every
      object under the prefix, so the row would stop naming an artifact and
      start naming a directory; the terminal segment stays literal (or a
      resolvable placeholder) so the shape match can still tell the artifact
      from its siblings.
    * ``**`` is rejected by the first two rules and named here because it is
      the form a reader reaches for out of habit.
    """
    count = template.count(WILDCARD_SEGMENT)
    if count == 0:
        return
    if count > 1:
        raise KeyTemplateError(
            f"s3_key_template={template!r} carries {count} '*' segments — at "
            f"most one producer-chosen segment is expressible (and '**' is "
            f"never legal); see nousergon_lib.artifact_freshness."
            f"validate_key_template (alpha-engine-config-I10200)"
        )
    segments = template.split("/")
    wildcard_at = [
        i for i, seg in enumerate(segments) if WILDCARD_SEGMENT in seg
    ][0]
    if segments[wildcard_at] != WILDCARD_SEGMENT:
        raise KeyTemplateError(
            f"s3_key_template={template!r} uses '*' inside the path segment "
            f"{segments[wildcard_at]!r} — the wildcard must occupy one WHOLE "
            f"segment (…/*/…), never part of one "
            f"(alpha-engine-config-I10200)"
        )
    if wildcard_at == len(segments) - 1:
        raise KeyTemplateError(
            f"s3_key_template={template!r} ends in '*' — a trailing wildcard "
            f"names a directory rather than an artifact and would match every "
            f"object under the prefix; the last segment must stay literal or "
            f"a resolvable placeholder (alpha-engine-config-I10200)"
        )


def _resolve_run_calendar(spec: ArtifactSpec) -> str:
    """Resolve the effective run-calendar for a ``continuous`` spec.

    Precedence (S3-contract-safe migration off the deprecated boolean):

    1. Explicit ``spec.run_calendar`` wins.
    2. Else ``active_hours_utc`` set ⇒ ``market_hours`` (the session-window
       producer's legacy declaration).
    3. Else ``all_days`` (the conservative default — preserves the prior
       24/7 wall-clock behavior for any continuous spec that declares
       nothing, so the migration never silently flips an un-migrated spec).

    Non-continuous cadences carry their own calendar gate; this is only
    consulted on the ``continuous`` path.
    """
    if spec.run_calendar is not None:
        return spec.run_calendar
    if spec.active_hours_utc is not None:
        return "market_hours"
    return "all_days"


# ── Dependency DAG ────────────────────────────────────────────────────────────
#
# The unit is `depends_on` (artifact → the upstream artifacts its producer
# reads). An artifact with no `depends_on` is a DAG *root*.


@dataclass(frozen=True)
class DependencyGraph:
    """Immutable adjacency view over a registry's ``depends_on`` edges.

    Built by :func:`build_dependency_graph`, which enforces the two
    registry-global invariants a single :class:`ArtifactSpec` cannot:
    referential integrity (every ``depends_on`` target is a real
    ``artifact_id``) and acyclicity.

    Attributes:
        depends_on: ``artifact_id`` → the upstream ids its producer reads.
        dependents: reverse edges — ``artifact_id`` → the downstream ids
            that read it.
        roots: ids with no ``depends_on`` (they read nothing tracked).
        leaves: ids nothing depends on (terminal deliverables).
    """

    depends_on: dict[str, tuple[str, ...]]
    dependents: dict[str, tuple[str, ...]]
    roots: tuple[str, ...]
    leaves: tuple[str, ...]


def build_dependency_graph(specs: Iterable[ArtifactSpec]) -> DependencyGraph:
    """Assemble a :class:`DependencyGraph` from registry specs.

    Enforces the two registry-global lineage invariants:

    * **Referential integrity** — every ``depends_on`` target is a real
      ``artifact_id`` in ``specs``. A dangling edge is a typo that would
      silently break localization, so it raises.
    * **Acyclicity** — the ``depends_on`` relation is a DAG. A cycle would
      make "walk to the first missing upstream" non-terminating and has no
      real-pipeline meaning, so it raises with the offending cycle.

    Raises:
        ValueError: on a duplicate ``artifact_id``, a dangling ``depends_on``
            target, or a dependency cycle.
    """
    specs = list(specs)
    depends_on: dict[str, tuple[str, ...]] = {}
    for spec in specs:
        if spec.artifact_id in depends_on:
            raise ValueError(
                f"duplicate artifact_id {spec.artifact_id!r} in dependency graph"
            )
        depends_on[spec.artifact_id] = tuple(spec.depends_on)

    all_ids = set(depends_on)
    dependents: dict[str, list[str]] = {aid: [] for aid in all_ids}
    for aid, ups in depends_on.items():
        for up in ups:
            if up not in all_ids:
                raise ValueError(
                    f"artifact {aid!r} depends_on unknown artifact {up!r} — "
                    f"dangling lineage edge (not an artifact_id in the registry)"
                )
            dependents[up].append(aid)

    # ── event_driven liveness-anchor referential integrity ──────────────
    # Every event_driven row delegates its liveness to a proxy named by
    # ``liveness_via``. The per-spec validator (_validate_liveness_via)
    # guarantees the field is present and non-self; the registry-global
    # invariants — enforceable only with all specs in hand — are:
    #   (1) the anchor is a real artifact_id in the registry (a dangling
    #       anchor silently blinds the row, the failure this cadence exists
    #       to prevent); and
    #   (2) the anchor is NOT itself event_driven (liveness must not chain
    #       into another never-paging row, or the whole chain is blind).
    cadence_by_id = {spec.artifact_id: spec.cadence for spec in specs}
    for spec in specs:
        if spec.cadence != "event_driven":
            continue
        anchor = spec.liveness_via
        if anchor not in all_ids:
            raise ValueError(
                f"event_driven artifact {spec.artifact_id!r} names "
                f"liveness_via={anchor!r} which is not an artifact_id in the "
                f"registry — dangling liveness anchor (the row would be "
                f"silently blind)"
            )
        if cadence_by_id[anchor] == "event_driven":
            raise ValueError(
                f"event_driven artifact {spec.artifact_id!r} names "
                f"liveness_via={anchor!r} which is itself event_driven — "
                f"liveness cannot chain into another never-paging row; the "
                f"anchor must be an independently freshness-monitored "
                f"(non-event_driven) deliverable"
            )

    _raise_on_cycle(depends_on)

    roots = tuple(sorted(a for a, ups in depends_on.items() if not ups))
    leaves = tuple(sorted(a for a in all_ids if not dependents[a]))
    return DependencyGraph(
        depends_on=depends_on,
        dependents={a: tuple(v) for a, v in dependents.items()},
        roots=roots,
        leaves=leaves,
    )


def _valid_trigger(trigger: object) -> bool:
    """True when ``trigger`` is a ``surface:target`` text, or a list of them.

    Accepts one text or a list of texts, each shaped ``surface:target`` with
    today's rules for ``events``, ``scheduler`` and ``gha``; an empty list is valid.
    """
    triggers = [trigger] if isinstance(trigger, str) else trigger
    if not isinstance(triggers, list):
        return False
    return all(
        isinstance(value, str) and _valid_trigger_text(value)
        for value in cast(list[object], triggers)
    )


def _valid_trigger_text(value: str) -> bool:
    """One ``producer_trigger`` entry: ``surface:target`` per the surface's shape rules."""
    surface, separator, target = value.partition(":")
    parts = target.split("/")
    return bool(
        separator
        and surface in {"events", "scheduler", "gha"}
        and target.strip()
        and not (surface == "gha" and (len(parts) != 3 or not all(parts)))
        and not (surface == "scheduler" and (len(parts) not in (1, 2) or not all(parts)))
    )


def _artifact_spec(merged: Mapping[object, object], declared: Collection[str]) -> ArtifactSpec:
    """Build one :class:`ArtifactSpec` from a merged registry row.

    Converts ``created_at`` and the list fields, and lets the dataclass raise on
    anything it rejects; :func:`registry_problems` catches what it raises.
    """
    values = {key: merged[key] for key in declared if key in merged}
    if isinstance(values.get("created_at"), str):
        values["created_at"] = date.fromisoformat(cast(str, values["created_at"]))
    for key in ("active_hours_utc", "produces", "depends_on"):
        value = values.get(key)
        if isinstance(value, list):
            values[key] = tuple(cast(list[object], value))
    # The dataclass validates dynamically loaded YAML field values.
    return ArtifactSpec(**cast(dict[str, Any], values))  # pyright: ignore[reportExplicitAny]


def registry_problems(document: object, extra_keys: Collection[str] = ()) -> list[str]:
    """Validate registry shape, rows and lineage, collecting independent failures."""
    if not isinstance(document, Mapping):
        return ["top level: expected a mapping"]
    document = cast(Mapping[object, object], document)
    rows = document.get("artifacts")
    if not isinstance(rows, list) or not rows:
        return ["artifacts: expected a non-empty list"]
    rows = cast(list[object], rows)
    problems = [
        f"top level: unknown key {key!r}"
        for key in document
        if key not in {"schema_version", "defaults", "artifacts", *extra_keys}
    ]
    declared = {item.name for item in fields(ArtifactSpec)}
    allowed = declared | {"producer_trigger", *extra_keys}
    defaults = document.get("defaults", {})
    if not isinstance(defaults, Mapping):
        problems.append("defaults: expected a mapping")
        defaults = {}
    defaults = cast(Mapping[object, object], defaults)
    problems.extend(f"defaults: unknown key {key!r}" for key in defaults if key not in allowed)
    specs: list[ArtifactSpec] = []
    for index, row in enumerate(rows):
        if not isinstance(row, Mapping):
            problems.append(f"row {index}: expected a mapping")
            continue
        row = cast(Mapping[object, object], row)
        name = row.get("artifact_id", f"row {index}")
        merged = dict(defaults) | dict(row)
        problems.extend(f"{name}: unknown key {key!r}" for key in merged if key not in allowed)
        if "producer_trigger" in merged and not _valid_trigger(merged["producer_trigger"]):
            problems.append(f"{name}: malformed producer_trigger")
        try:
            specs.append(_artifact_spec(merged, declared))
        except (ValueError, TypeError, KeyError) as exc:
            problems.append(f"{name}: {exc}")
    if len(specs) == len(rows):
        try:
            _ = build_dependency_graph(specs)
        except ValueError as exc:
            problems.append(str(exc))
    return problems


def _raise_on_cycle(depends_on: dict[str, tuple[str, ...]]) -> None:
    """DFS three-colouring; raise ValueError naming a cycle if one exists."""
    WHITE, GREY, BLACK = 0, 1, 2
    colour = dict.fromkeys(depends_on, WHITE)

    def visit(node: str, path: list[str]) -> None:
        colour[node] = GREY
        path.append(node)
        for up in depends_on.get(node, ()):
            if colour[up] == GREY:
                cyc = path[path.index(up):] + [up]
                raise ValueError(
                    "dependency cycle in ARTIFACT_REGISTRY depends_on: "
                    + " -> ".join(cyc)
                )
            if colour[up] == WHITE:
                visit(up, path)
        path.pop()
        colour[node] = BLACK

    for aid in depends_on:
        if colour[aid] == WHITE:
            visit(aid, [])
