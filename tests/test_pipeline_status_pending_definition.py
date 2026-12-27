"""A spine stage declared ahead of its definition tolerates EITHER merge order.

A spine stage can enter :data:`PIPELINE_STAGE_ORDER` here before any
definition has it. Two pull requests then deadlock: the consumer's pin bump
reads the data repository's ``main`` and finds no such state, while the pull
request that adds the state runs the consumer's tests on the consumer's OLD
pin. Each is red on the other's ``main``.

These are mutation tests: each one simulates the mirror PR's view by patching
the registry and asserts the verdict that view must produce.
"""

from __future__ import annotations

import pytest

from nousergon_lib.pipeline_status import (
    PENDING_DEFINITION_STAGES,
    PIPELINE_STAGE_ORDER,
    RunStatus,
    WorkVerdict,
    classify_work,
    pending_definition_stages_for,
    registry,
)
from nousergon_lib.pipeline_status.cycle_shape import CycleVerdict, build_cycle_shape

EOD = "ne-postclose-trading-pipeline"
NEW = "LaunchSomeNewDailySpot"


@pytest.fixture
def new_stage_declared(monkeypatch):
    """The library side of the pair: a new stage in the spine, NOT yet pending."""
    order = dict(PIPELINE_STAGE_ORDER)
    order[EOD] = (*order[EOD], NEW)
    monkeypatch.setattr(registry, "PIPELINE_STAGE_ORDER", order)
    return order


@pytest.fixture
def new_stage_pending(new_stage_declared, monkeypatch):
    pending = {k: dict(v) for k, v in PENDING_DEFINITION_STAGES.items()}
    pending[EOD][NEW] = "a tracking reference (test fixture)"
    monkeypatch.setattr(registry, "PENDING_DEFINITION_STAGES", pending)
    return pending


def test_every_pipeline_has_a_pending_map_and_every_entry_names_a_spine_stage():
    assert set(PENDING_DEFINITION_STAGES) == set(PIPELINE_STAGE_ORDER)
    for pipeline, entries in PENDING_DEFINITION_STAGES.items():
        for stage, ref in entries.items():
            assert stage in PIPELINE_STAGE_ORDER[pipeline], (
                f"{pipeline}: pending marker {stage!r} names no spine stage — a "
                f"marker for nothing hides nothing and should be deleted"
            )
            assert ref.strip(), f"{pipeline}:{stage} pending marker must name its tracking issue"


def test_arn_and_bare_name_resolve_the_same_pending_set(new_stage_pending):
    arn = f"arn:aws:states:us-east-1:000000000000:stateMachine:{EOD}"
    # >=, not ==: the registry declares a real pending entry
    # (WaitForCollectionManifests) for this pipeline too, alongside the
    # fixture's synthetic NEW.
    assert pending_definition_stages_for(arn) == pending_definition_stages_for(EOD)
    assert NEW in pending_definition_stages_for(EOD)


def _eod_run(entered):
    return classify_work(
        state_machine_name=EOD, status=RunStatus.SUCCEEDED, entered_states=entered
    )


def test_a_run_of_the_old_definition_is_complete_while_the_stage_is_pending(new_stage_pending):
    outcome = _eod_run(list(PIPELINE_STAGE_ORDER[EOD]))
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert NEW not in outcome.stages_missing


def test_an_unmarked_stage_not_entered_is_still_partial(new_stage_declared):
    outcome = _eod_run(list(PIPELINE_STAGE_ORDER[EOD]))
    assert outcome.verdict is WorkVerdict.INCOMPLETE
    assert outcome.stages_missing == (NEW,)


def test_a_pending_stage_that_was_entered_counts_as_entered(new_stage_pending):
    outcome = _eod_run([*PIPELINE_STAGE_ORDER[EOD], NEW])
    assert outcome.verdict is WorkVerdict.COMPLETED
    assert NEW in outcome.stages_entered


def test_a_cycle_of_the_old_definition_is_complete_while_the_stage_is_pending(new_stage_pending):
    entered = list(PIPELINE_STAGE_ORDER[EOD])
    shape = build_cycle_shape(
        pipeline=EOD,
        run_date="2026-09-14",
        outcomes=[(_eod_run(entered), "eod", entered)],
    )
    assert shape.verdict is CycleVerdict.COMPLETED
    assert NEW not in shape.stages_missing


def test_a_cycle_missing_an_unmarked_stage_is_not_complete(new_stage_declared):
    entered = list(PIPELINE_STAGE_ORDER[EOD])
    shape = build_cycle_shape(
        pipeline=EOD,
        run_date="2026-09-14",
        outcomes=[(_eod_run(entered), "eod", entered)],
    )
    assert shape.verdict is not CycleVerdict.COMPLETED
    assert shape.stages_missing == (NEW,)


# ── A spine stage named ``WaitFor*`` ─────────────────────────────────────────
#
# Every consumer's name-keyed guard (``test_wait_companions_in_json_are_in_
# wait_grouping`` in the dashboard and data repositories) requires EVERY
# ``WaitFor*`` state in a definition to have a WAIT_GROUPING row. A spine stage
# that happens to carry that prefix (``WaitForCollectionManifests``, the
# collection-readiness probe Task) therefore needs a row too — and the row has
# to map to ITSELF, or the read layer folds a spine stage into some other row.


def _wait_named_spine_stages() -> set[tuple[str, str]]:
    return {
        (pipeline, stage)
        for pipeline, spine in PIPELINE_STAGE_ORDER.items()
        for stage in spine
        if stage.startswith("WaitFor")
    }


def test_there_is_a_wait_named_spine_stage_to_check():
    """Non-vacuity: the guard below must have something to grade. (The
    post-close WaitForCollectionManifests moved to the reconcile machine with
    the post-close split.)"""
    assert ("ne-postclose-reconcile-pipeline", "WaitForCollectionManifests") in (
        _wait_named_spine_stages()
    )
