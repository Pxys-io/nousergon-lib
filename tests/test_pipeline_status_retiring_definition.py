"""A run is not short of a stage that is declared retiring, whether or not its definition still has it."""

from __future__ import annotations

import pytest

from nousergon_lib.pipeline_status import (
    PIPELINE_STAGE_ORDER,
    RETIRING_DEFINITION_STAGES,
    RunStatus,
    WorkVerdict,
    classify_work,
    registry,
    retiring_definition_stages_for,
)
from nousergon_lib.pipeline_status.cycle_shape import CycleVerdict, build_cycle_shape

EOD = "ne-postclose-trading-pipeline"
OLD = "LaunchSomeOldDailySpot"


@pytest.fixture
def old_stage_declared(monkeypatch):
    order = dict(PIPELINE_STAGE_ORDER)
    order[EOD] = (*order[EOD], OLD)
    monkeypatch.setattr(registry, "PIPELINE_STAGE_ORDER", order)


@pytest.fixture
def old_stage_retiring(old_stage_declared, monkeypatch):
    retiring = {k: dict(v) for k, v in RETIRING_DEFINITION_STAGES.items()}
    retiring[EOD][OLD] = "test fixture"
    monkeypatch.setattr(registry, "RETIRING_DEFINITION_STAGES", retiring)
    return retiring


def test_every_pipeline_has_a_retiring_map_and_every_entry_names_a_spine_stage():
    assert set(RETIRING_DEFINITION_STAGES) == set(PIPELINE_STAGE_ORDER)
    for pipeline, entries in RETIRING_DEFINITION_STAGES.items():
        for stage, ref in entries.items():
            assert stage in PIPELINE_STAGE_ORDER[pipeline], (
                f"{pipeline}: retiring marker {stage!r} names no spine stage — a "
                f"marker for nothing hides nothing and should be deleted"
            )
            assert ref.strip(), f"{pipeline}:{stage} retiring marker must name its tracking reference"


def test_arn_and_bare_name_resolve_the_same_retiring_set(old_stage_retiring):
    arn = f"arn:aws:states:us-east-1:000000000000:stateMachine:{EOD}"
    # EOD already carries real retiring entries; the fixture adds OLD
    # alongside them.
    assert retiring_definition_stages_for(arn) == retiring_definition_stages_for(EOD)
    assert OLD in retiring_definition_stages_for(EOD)


def _eod_run(entered):
    return classify_work(
        state_machine_name=EOD, status=RunStatus.SUCCEEDED, entered_states=entered
    )


def test_a_run_missing_the_retiring_stage_is_still_complete(old_stage_retiring):
    """Post-cutover execution: the retiring state can never be entered again,
    and that must not read as partial_success forever."""
    outcome = _eod_run(list(PIPELINE_STAGE_ORDER[EOD]))
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert OLD not in outcome.stages_missing


def test_an_unmarked_stage_not_entered_is_still_partial(old_stage_declared):
    outcome = _eod_run(list(PIPELINE_STAGE_ORDER[EOD]))
    assert outcome.verdict is WorkVerdict.INCOMPLETE
    assert outcome.stages_missing == (OLD,)


def test_a_retiring_stage_that_was_entered_still_counts_as_entered(old_stage_retiring):
    """Pre-cutover: the state still exists and a normal run still enters it."""
    outcome = _eod_run([*PIPELINE_STAGE_ORDER[EOD], OLD])
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert OLD in outcome.stages_entered


def test_a_cycle_missing_the_retiring_stage_is_still_complete(old_stage_retiring):
    entered = list(PIPELINE_STAGE_ORDER[EOD])
    shape = build_cycle_shape(
        pipeline=EOD,
        run_date="2026-09-21",
        outcomes=[(_eod_run(entered), "eod", entered)],
    )
    assert shape.verdict is CycleVerdict.COMPLETED
    assert OLD not in shape.stages_missing


def test_a_cycle_missing_an_unmarked_stage_is_not_complete(old_stage_declared):
    entered = list(PIPELINE_STAGE_ORDER[EOD])
    shape = build_cycle_shape(
        pipeline=EOD,
        run_date="2026-09-21",
        outcomes=[(_eod_run(entered), "eod", entered)],
    )
    assert shape.verdict is not CycleVerdict.COMPLETED
    assert shape.stages_missing == (OLD,)


# ── The decoupled data cutover's retirement, completed ──

_RETIRED_BY_THE_CUTOVER = {
    "ne-weekly-freshness-pipeline": ("MorningEnrich", "DataPhase1"),
    "ne-preopen-trading-pipeline": ("LaunchMorningEnrichSpot", "LaunchMorningArcticAppendSpot"),
    "ne-postclose-trading-pipeline": (
        "LaunchPostMarketDataSpot",
        "LaunchPostMarketArcticAppendSpot",
        "LaunchEdgarPitFundamentalsDailySpot",
    ),
}

#: Where the stage that replaced the retired legs lives now. One pipeline was
#: split after the cutover: its WaitForCollectionManifests moved, unrenamed,
#: to the reconcile machine.
_REPLACEMENT_HOME = {
    "ne-postclose-trading-pipeline": "ne-postclose-reconcile-pipeline",
}


@pytest.mark.parametrize("pipeline", sorted(_RETIRED_BY_THE_CUTOVER))
def test_the_cutover_stages_left_the_spine_and_their_markers_with_them(pipeline):
    """The lockstep release for the cutover: the retired stages are gone
    from the spine AND from the retiring map (a marker that outlives its state
    fails the definition owner's stale-retiring contract test), and the stage
    that replaced them is no longer pending (a pending marker on a landed
    state fails its stale-pending test)."""
    spine = PIPELINE_STAGE_ORDER[pipeline]
    retired = _RETIRED_BY_THE_CUTOVER[pipeline]
    assert not set(retired) & set(spine), f"{pipeline}: {set(retired) & set(spine)}"
    assert not set(retired) & retiring_definition_stages_for(pipeline)
    home = _REPLACEMENT_HOME.get(pipeline, pipeline)
    assert "WaitForCollectionManifests" in PIPELINE_STAGE_ORDER[home]
    assert "WaitForCollectionManifests" not in registry.pending_definition_stages_for(home)


# ── The v1 weekly data copies, retiring ──

WEEKLY = "ne-weekly-freshness-pipeline"

#: The Saturday cadence skips these two v1 data copies, because the v2
#: ``ne-data-collection-weekly`` is the one writer of those datasets. They
#: are still present in the pipeline definition.
_V1_DATA_COPIES = ("RAGIngestion", "DataPhase2")


def _weekly_cadence_walk() -> list[str]:
    """The walk of a perfect scheduled Saturday: every spine stage except the
    two the cadence skips, plus the parity witness (the trigger also carries
    ``skip_parity``)."""
    spine = PIPELINE_STAGE_ORDER[WEEKLY]
    walk = [s for s in spine if s not in _V1_DATA_COPIES and s not in ("ParityParallel", "PitParityCompare")]
    return [*walk, "MarkParityVerdictUnknownByCadence"]


def _weekly_run(entered):
    return classify_work(state_machine_name=WEEKLY, status=RunStatus.SUCCEEDED, entered_states=entered)


def test_a_perfect_saturday_run_skipping_the_v1_copies_is_complete():
    """A run that skips exactly these two still counts as complete."""
    outcome = _weekly_run(_weekly_cadence_walk())
    assert not set(_V1_DATA_COPIES) & set(outcome.stages_missing)
    # Parity is NOT excused per execution (that is the cycle fold's job).
    assert set(outcome.stages_missing) == {"ParityParallel", "PitParityCompare"}


def test_a_perfect_saturday_cycle_skipping_the_v1_copies_is_complete_with_only_parity_declared():
    walk = _weekly_cadence_walk()
    shape = build_cycle_shape(
        pipeline=WEEKLY,
        run_date="2026-10-16",
        outcomes=[(_weekly_run(walk), "weekly", walk)],
    )
    assert shape.verdict is CycleVerdict.COMPLETED
    assert shape.stages_missing == ()
    assert set(shape.stages_declared_skipped) == {"ParityParallel", "PitParityCompare"}


def test_a_full_scope_saturday_run_skipping_only_the_v1_copies_is_a_full_run():
    """An operator run with skip_parity false: full scope, the v1 copies apart."""
    walk = [s for s in PIPELINE_STAGE_ORDER[WEEKLY] if s not in _V1_DATA_COPIES]
    outcome = _weekly_run(walk)
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert outcome.reason == "full_run"


def test_the_retiring_markers_do_not_excuse_any_other_weekly_stage():
    walk = [s for s in _weekly_cadence_walk() if s != "Scanner"]
    shape = build_cycle_shape(
        pipeline=WEEKLY,
        run_date="2026-10-16",
        outcomes=[(_weekly_run(walk), "weekly", walk)],
    )
    assert shape.verdict is not CycleVerdict.COMPLETED
    assert shape.stages_missing == ("Scanner",)


def test_a_run_that_still_enters_the_v1_copies_counts_them_as_entered():
    """An off-cycle operator run that still runs both v1 copies."""
    walk = list(PIPELINE_STAGE_ORDER[WEEKLY])
    outcome = _weekly_run(walk)
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert set(_V1_DATA_COPIES) <= set(outcome.stages_entered)
