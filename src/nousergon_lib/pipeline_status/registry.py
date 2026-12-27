"""The stages of each Step Functions pipeline: which ones its work is, and which are pending, retiring or replaced."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Final

# ── Work-verdict declarations (alpha-engine-config-I8045) ─────────────────
#
# Two declarations, and the whole three-way verdict in
# :mod:`nousergon_lib.pipeline_status.work` rests on them. Both are
# DECLARED rather than inferred, per ``observability-policy.md`` §8.3 —
# a skip that has to be guessed at from a duration is a threshold wearing a
# taxonomy's clothes, and it silently reclassifies every time the graph
# changes shape.


#: The substantive spine of each pipeline: the stages whose entry is what
#: "the pipeline ran" MEANS. An execution that succeeds without entering
#: these did not do the work, however green its status.
#:
#: Lifted here from ``crucible-dashboard/loaders/pipeline_status_loader.py``
#: (``RELIABILITY_STAGE_ORDER``) on second adoption — the console adapters,
#: the grading tiles, the watchdog Lambdas and the SF-watch scripts all need
#: the same list, and a spine that lives in one consumer is a spine the
#: other consumers get wrong. ``shared-code-policy.md``.
#:
#: Ordered deepest-last: :func:`cycles._depth_of` reads position as progress.
#:
#: It is a judgment (whose entry is what "the pipeline ran" means), so it is written here and not derived from a
#: definition. The repository that owns the definitions tests that each name is in them.
PIPELINE_STAGE_ORDER: Final[dict[str, tuple[str, ...]]] = {
    "ne-weekly-freshness-pipeline": (
        # alpha-engine-config-I11269 (decoupled data cutover): the v1
        # MorningEnrich/DataPhase1 legs are gone from the definition, replaced
        # by the bounded manifest-readiness wait.
        "WaitForCollectionManifests",
        # RAGIngestion and DataPhase2 are RETIRING (alpha-engine-config-I12271):
        # the Saturday cadence skips them so v2 is the one writer of
        # D15/D16/D46. See RETIRING_DEFINITION_STAGES.
        "RAGIngestion",
        "Scanner",
        "SignalsEnvelope",
        "PredictorTraining",
        "DataPhase2",
        # alpha-engine-config-I10199 deliverable 2. The eval-judge chain had
        # NO representative here at all, so `cycle_shape` was structurally
        # incapable of calling an unjudged week `incomplete` — a week nobody
        # judged rendered green on every surface that reads the cycle verdict.
        #
        # WHY THIS NAME, walked from the live weekly definition 2026-09-08
        # (the chain is branch 0 of `ResearchPredictorParallel`):
        #
        #   CheckSkipEvalJudge --skip--> CheckSkipRationaleClustering (past it)
        #   CheckSkipEvalJudge --work--> ComputeEvalCadence -> CheckMonthlyCadence
        #     -> EvalJudgeSubmitWeekly | EvalJudgeSubmitFirstSaturday   (a FORK)
        #        -> EvalJudgeEmptyPlan ---------------------> EvalRollingMean
        #        -> PrepareEvalJudgeSpotDispatch -> ... -> EvalJudgeProcess
        #                                                -> EvalRollingMean
        #        -> (any Extract*Error) -> MarkEvalJudgeDegraded
        #                                                -> EvalRollingMean
        #
        # `EvalRollingMean` is the UNIQUE convergence point of every non-skip
        # route — the happy path, the contract-declared empty plan
        # (`sf-pipeline-policy.md` §2.3a rule 3) and the degraded path — and
        # it is on no skip route. So its non-entry means exactly one thing:
        # the eval chain did not run. Every other candidate is a fork
        # (`EvalJudgeSubmit*`, monthly cadence) or is legitimately bypassed
        # (`EvalJudgeProcess`, by the empty-plan and degraded routes), and
        # declaring one of those would make the cycle permanently incomplete
        # on the weeks it is correctly absent — `alpha-engine-config-I10175`.
        #
        # This is entry, not honesty about what was PRODUCED: 2026-08-15
        # entered `EvalRollingMean` and still produced nothing, because the
        # stage returned `status: OK` over an ERRORed `agent_quality`
        # sub-result. That class is `sf-pipeline-policy.md` §2.3b
        # (`SFP-2.3b-stage-status-is-the-worst-substatus`, nous-ergon-ops-PR1119)
        # and is fixed at its source in `crucible-research`. The two are
        # complementary and neither substitutes for the other.
        #
        # A DELIBERATE skip of the judge stays expressible: the caller drops
        # this name from the `stage_spine` it passes to `read_cycle_shape` /
        # `read_coverage_sweep` (nousergon-lib-PR392), because only the caller
        # can read `run_scope.json`. It is never inferred here.
        "EvalRollingMean",
        "Backtester",
        "ParityParallel",
        "PitParityCompare",
        "ModelZooSelect",
        "ModelZooTrainMap",
        "EvaluatorDiagnostics",
        "EvaluatorOptimize",
        "ReportCard",
        "Director",
    ),
    "ne-preopen-trading-pipeline": (
        "StartExecutorEC2",
        "CodeFreshnessGate",
        "CorrectnessVerdictGate",
        # alpha-engine-config-I11269: LaunchMorningEnrichSpot /
        # LaunchMorningArcticAppendSpot are gone from the definition, replaced
        # by the bounded manifest-readiness wait (registry entries kept for
        # pre-cutover executions).
        "WaitForCollectionManifests",
        "PredictorInference",
        "CheckPredictorCoverage",
        "RunMorningPlanner",
        "RunDaemon",
    ),
    "ne-postclose-trading-pipeline": (
        # alpha-engine-config-I11269: LaunchPostMarketDataSpot /
        # LaunchPostMarketArcticAppendSpot / LaunchEdgarPitFundamentalsDailySpot
        # are gone from the definition, replaced by the bounded
        # manifest-readiness wait (registry entries kept for pre-cutover
        # executions).
        #
        # nousergon-data-PR1996 (the post-close split, alpha-engine-config-
        # I11269 follow-up): this machine now runs only what can run right
        # after the close. WaitForCollectionManifests / EODReconcile /
        # StopTradingInstance moved, unrenamed, to
        # ne-postclose-reconcile-pipeline below, so they left this spine
        # OUTRIGHT rather than through RETIRING_DEFINITION_STAGES: the owner
        # repo's contract test fails on a retiring marker whose state is gone
        # (stale_retiring_stages), and PR1996 is the change that removes them
        # here. Dropping a stage from a spine never reds a consumer's
        # existence check, which is one-directional, so this release is safe
        # against nousergon-data main both before and after PR1996 deploys.
        "CaptureSnapshot",
    ),
    # nousergon-data-PR1996: the collector-dependent half of the post-close
    # run (infrastructure/step_function_eod_reconcile.json). Same judgment the
    # three stages carried on the single post-close machine: the readiness
    # wait, the reconcile, and the box stop every non-failing route converges
    # on. The heal-loop route reaches StopTradingInstance without entering
    # EODReconcile, which it also did before the split.
    "ne-postclose-reconcile-pipeline": (
        "WaitForCollectionManifests",
        "EODReconcile",
        "StopTradingInstance",
    ),
}


#: Terminal states that end an execution SUCCEEDED having deliberately not
#: done the work. Reaching one is CORRECT behaviour and must never page —
#: and must never be counted as a completed cycle either.
#:
#: Verified against the live state-machine definitions on 2026-08-21:
#:
#: - ``WeeklyRunDaySkip`` (``Succeed``) — the weekly cron fires THU-SAT and
#:   this gate self-selects the single correct day, so on a normal week 2 of
#:   the 3 firings land here before any spend. Its own definition comment
#:   calls it a "designed no-op ... this state produces no artifacts on
#:   purpose". Measured: 2.7-5.7s, five states entered, zero spine stages.
#: - ``ShellRunComplete`` (``Succeed``) — the Friday-PM preflight-only "shell
#:   run". Green preflight, no completion marker, no artifacts.
#: - ``NotifyHolidaySkip`` (``Task`` with ``End: true``) — the preopen
#:   market-holiday skip. A Task, not a ``Succeed``: a reader that looks only
#:   for ``Succeed``-typed terminals misses it, which is why this is a
#:   declared name list rather than a walk of the definition by type.
#:
#: ``ne-postclose-trading-pipeline`` and ``ne-postclose-reconcile-pipeline``
#: have no skip terminal — their market-hours gate routes to
#: ``MarketHoursBlocked``, a ``Fail``.
SKIP_TERMINALS: Final[dict[str, frozenset[str]]] = {
    "ne-weekly-freshness-pipeline": frozenset({"WeeklyRunDaySkip", "ShellRunComplete"}),
    "ne-preopen-trading-pipeline": frozenset({"NotifyHolidaySkip"}),
    "ne-postclose-trading-pipeline": frozenset(),
    "ne-postclose-reconcile-pipeline": frozenset(),
}


#: Spine stages declared here before the definition that will contain them: pipeline -> {stage: tracking reference}.
#: An execution that did not enter one is not short of it, because a definition without the state can't enter it. The
#: change that lands the definition takes the entry out.
PENDING_DEFINITION_STAGES: Final[dict[str, dict[str, str]]] = {
    # Every pipeline keeps its (possibly empty) map: consumers and tests index
    # by pipeline name. WaitForCollectionManifests left this map when the
    # cutover PR landed its definition (alpha-engine-config-I11269).
    "ne-weekly-freshness-pipeline": {},
    "ne-preopen-trading-pipeline": {},
    "ne-postclose-trading-pipeline": {},
    "ne-postclose-reconcile-pipeline": {},
}


#: The same for the other direction: stages whose definition is going away: pipeline -> {stage: tracking reference}.
#: An execution that did not enter one is not short of it. The entry leaves once the definition is gone.
RETIRING_DEFINITION_STAGES: Final[dict[str, dict[str, str]]] = {
    # Every pipeline keeps its (possibly empty) map, as for
    # PENDING_DEFINITION_STAGES. The seven v1 data stages marked here by
    # alpha-engine-config-I11267 left the spine with this map when the cutover
    # PR removed their states (alpha-engine-config-I11269).
    #
    # alpha-engine-config-I12271: the v1 copies of the two remaining weekly
    # data stages. Since nousergon-data-PR2025 (2026-10-02,
    # alpha-engine-config-I11832) the Saturday trigger Input carries
    # skip_data_phase2 + skip_rag_ingestion, so v2 ne-data-collection-weekly
    # (alternative-phase-two, rag-weekly-ingestion) is the ONE writer of
    # D15/D16/D46, and no scheduled execution enters either state again. The
    # states are still in step_function.json — removing them is I11832's
    # open follow-up — which is exactly the window this map exists for. Under
    # the I11987 option A ruling an input flag excuses nothing, so without
    # these markers every scheduled Saturday graded not_clean, missing
    # exactly these two. When nousergon-data drops the states, its
    # stale-retiring contract test forces the release that removes them from
    # the spine and from this map (the nousergon-lib-PR449 shape).
    "ne-weekly-freshness-pipeline": {
        "RAGIngestion": "alpha-engine-config-I12271 (v2 rag-weekly-ingestion owns D16/D46, I11832)",
        "DataPhase2": "alpha-engine-config-I12271 (v2 alternative-phase-two owns D15, I11832)",
    },
    "ne-preopen-trading-pipeline": {},
    "ne-postclose-trading-pipeline": {},
    "ne-postclose-reconcile-pipeline": {},
}


#: Cadence-declared skips, as EVIDENCE in the execution's own state walk —
#: pipeline -> {marker state name: the spine stages its entry proves were
#: skipped by declaration}.
#:
#: **Why this exists (``alpha-engine-config-I11170``).** The live Saturday
#: EventBridge trigger's Input carries ``skip_parity: true``, so the weekly
#: pipeline never intends to enter ``ParityParallel`` /
#: ``PitParityCompare``. Measured 2026-09-19, the cycle markers for
#: 2026-09-11 and 2026-09-18 both read ``incomplete (partial_cycle), stages
#: 15/16, missing PitParityCompare`` — on a cycle whose underlying run
#: (``watch-rerun-2026-09-18-3``) SUCCEEDED with ``degraded_summary.degraded:
#: false``. A surface that cannot reach a non-``incomplete`` verdict while
#: the cadence stays as declared cannot distinguish "off by design" from
#: "broken", which is the whole job of the verdict.
#:
#: **The evidence rule, and why it is not a config read.** A stage is
#: declared-skipped ONLY when a marker state whose entry PROVES the
#: declaration is in the execution's ``all_states_entered``. The state
#: machine enters ``MarkParityVerdictUnknownByCadence`` precisely when the
#: cadence set ``skip_parity``, so the declaration is already a fact in the
#: execution history and the library does not have to grow a reader for the
#: trigger Input, ``run_scope.json`` or EventBridge — which would also make
#: :func:`~.cycle_shape.build_cycle_shape` impure.
#:
#: The inverse inference is FORBIDDEN: a stage's mere ABSENCE never implies a
#: skip. That tautology would forgive every missing stage, and
#: ``sf-pipeline-policy.md`` §2.3a is explicit that absence is UNKNOWN, never
#: a pass. Not-entered with no marker stays MISSING.
#:
#: Distinct from :data:`PENDING_DEFINITION_STAGES` in MEANING while sharing
#: its shape: pending means "the definition cannot enter this stage yet" and
#: is transitional; a cadence skip means "the plan for this run excluded the
#: stage" and is as permanent as the cadence. They are also rendered
#: differently — a declared skip is its own visible state on the cycle
#: surface (:attr:`~.cycle_shape.CycleShape.stages_declared_skipped`), never
#: folded into the entered count and never silently dropped.
#:
#: Gotcha, measured 2026-09-19: ``MarkParityVerdictUnknownByCadence`` is
#: currently UNREACHABLE on recovery runs, because ``CheckSkipBacktester``'s
#: skip edge jumps straight to ``CheckSkipEvaluator`` and routes around
#: ``CheckSkipParity`` (``alpha-engine-config-I11103``, fixed in
#: ``nousergon-data``'s ``step_function.json``). This map is written against
#: the marker's NAME and starts changing live verdicts only once that lands.
CADENCE_SKIP_MARKER_STAGES: Final[dict[str, dict[str, tuple[str, ...]]]] = {
    "ne-weekly-freshness-pipeline": {
        "MarkParityVerdictUnknownByCadence": ("ParityParallel", "PitParityCompare"),
    },
    "ne-preopen-trading-pipeline": {},
    "ne-postclose-trading-pipeline": {},
    "ne-postclose-reconcile-pipeline": {},
}


def _pipeline_name(state_machine: str) -> str:
    return state_machine.rsplit(":", 1)[-1] if state_machine else ""


def pending_definition_stages_for(state_machine: str) -> frozenset[str]:
    """Spine stages declared ahead of their definition, for an ARN or bare name."""
    return frozenset(PENDING_DEFINITION_STAGES.get(_pipeline_name(state_machine), {}))


#: Spine stages whose slot an execution of a PRE-CHANGE definition served
#: under a predecessor's name: ``{pipeline: {successor: (predecessor, ...)}}``
#: (alpha-engine-config-I12271).
#:
#: Every grader judges an execution against TODAY's spine. When a change
#: REPLACES stages, an execution that ran the old definition could never have
#: entered the successor, so it read as short a stage that did not exist yet
#: — the 28-day substrate window graded every pre-cutover preopen cycle as
#: missing ``WaitForCollectionManifests`` (measured on the evaluator's fold:
#: preopen 2/19 on the 2026-10-02 card's window).
#:
#: Entering ANY predecessor is EVIDENCE in the walk that the execution ran a
#: definition without the successor; the successor is then not missing for
#: that walk. Absence is never the trigger: a walk that entered neither a
#: predecessor nor the successor is still short the successor. The excused
#: successor is NOT reported as entered, so ``stage_coverage`` is unchanged.
#:
#: Lifetime: an entry is dead once no pre-change execution can sit in any
#: consumer's trailing window. The I11269 cutover (nousergon-data-PR1930,
#: merged 2026-09-28) leaves the evaluator's 28-day window around 2026-10-31;
#: delete these two entries then (Re-exam: 2026-11-02).
SUPERSEDED_STAGES: Final[dict[str, dict[str, tuple[str, ...]]]] = {
    "ne-weekly-freshness-pipeline": {
        "WaitForCollectionManifests": ("MorningEnrich", "DataPhase1"),
    },
    "ne-preopen-trading-pipeline": {
        "WaitForCollectionManifests": ("LaunchMorningEnrichSpot", "LaunchMorningArcticAppendSpot"),
    },
    "ne-postclose-trading-pipeline": {},
    "ne-postclose-reconcile-pipeline": {},
}


def superseded_stages_served(state_machine: str, states_entered: Iterable[str]) -> frozenset[str]:
    """Successor stages whose predecessor this walk entered (see SUPERSEDED_STAGES)."""
    entered = set(states_entered)
    table = SUPERSEDED_STAGES.get(_pipeline_name(state_machine), {})
    return frozenset(succ for succ, preds in table.items() if entered.intersection(preds))


def retiring_definition_stages_for(state_machine: str) -> frozenset[str]:
    """Spine stages declared retiring, for an ARN or bare name."""
    return frozenset(RETIRING_DEFINITION_STAGES.get(_pipeline_name(state_machine), {}))


def declared_skip_stages_for(
    state_machine: str, states_entered: Iterable[str]
) -> frozenset[str]:
    """Spine stages a cadence-declared skip marker PROVES were skipped.

    ``states_entered`` is every state name the cycle's contributing
    executions entered — pass the union, not one execution's walk, because a
    recovery tail can carry the marker for a cycle whose scheduled execution
    did not.

    Evidence-based and one-directional: a stage appears here only because a
    marker state naming it was entered. An unknown pipeline, an unknown state
    name, or an empty walk all yield the empty set, so the caller's ``missing``
    set is unchanged — absence is never read as a declaration
    (``sf-pipeline-policy.md`` §2.3a).
    """
    markers = CADENCE_SKIP_MARKER_STAGES.get(_pipeline_name(state_machine), {})
    if not markers:
        return frozenset()
    skipped: set[str] = set()
    for state in states_entered:
        stages = markers.get(str(state))
        if stages:
            skipped.update(stages)
    return frozenset(skipped)


def stage_order_for(state_machine: str) -> tuple[str, ...]:
    """Declared substantive spine for a state machine ARN or bare name.

    Returns ``()`` for an undeclared pipeline — callers must treat that as
    "cannot be judged" and raise, never as "nothing was expected, so it
    passed". :func:`work.classify_work` does exactly that.
    """
    name = state_machine.rsplit(":", 1)[-1] if state_machine else ""
    return PIPELINE_STAGE_ORDER.get(name, ())


def skip_terminals_for(state_machine: str) -> frozenset[str]:
    """Declared no-work terminals for a state machine ARN or bare name."""
    name = state_machine.rsplit(":", 1)[-1] if state_machine else ""
    return SKIP_TERMINALS.get(name, frozenset())
