"""The order of the stages that the registry declares."""

from __future__ import annotations

from nousergon_lib.pipeline_status import registry


def test_preopen_correctness_gate_follows_code_freshness_gate() -> None:
    spine = registry.PIPELINE_STAGE_ORDER["ne-preopen-trading-pipeline"]
    freshness_index = spine.index("CodeFreshnessGate")
    assert spine[freshness_index + 1] == "CorrectnessVerdictGate"
    assert "WaitForCorrectnessVerdict" not in spine


def test_postclose_split_moves_the_collector_stages_to_the_reconcile_machine() -> None:
    """The post-close run is split in two, and the three collector-dependent
    spine stages moved, unrenamed, to ``ne-postclose-reconcile-pipeline``.

    They must leave the post-close spine OUTRIGHT, not via
    RETIRING_DEFINITION_STAGES: the data repository's contract test is strict about
    a retiring marker whose state is gone, and a stage declared on both
    machines would make every post-close cycle ``partial_success`` for a stage
    that machine can no longer enter.
    """
    moved = ("WaitForCollectionManifests", "EODReconcile", "StopTradingInstance")
    postclose = registry.PIPELINE_STAGE_ORDER["ne-postclose-trading-pipeline"]
    reconcile = registry.PIPELINE_STAGE_ORDER["ne-postclose-reconcile-pipeline"]
    assert reconcile == moved
    assert not set(moved) & set(postclose)
    assert "CaptureSnapshot" in postclose
    for pipeline in ("ne-postclose-trading-pipeline", "ne-postclose-reconcile-pipeline"):
        assert not registry.RETIRING_DEFINITION_STAGES[pipeline]
        assert not registry.PENDING_DEFINITION_STAGES[pipeline]
