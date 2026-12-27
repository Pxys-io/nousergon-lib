"""What a run of the Step Functions pipelines did.

- :mod:`.registry`: which stages each pipeline has, in order, and where each stage's output is.
- :mod:`.cycle_shape` and :mod:`.completion_marker`: did a whole cycle complete, over all of its executions?
- :mod:`.work` and :mod:`.coverage`: did an execution do its work, and did each stage leave its output?
"""

from __future__ import annotations

from .completion_marker import (
    MARKER_PREFIX,
    augment_marker,
    decode_marker,
    marker_key,
    merge_cycle_shape,
    read_marker,
)
from .coverage import (
    CoverageSweep,
    RowState,
    StageRow,
    publish_sweep,
    read_coverage_sweep,
    render_rows,
    sweep_coverage,
)
from .cycle_shape import (
    CONTRIBUTING_ROLES,
    CycleExecution,
    CycleShape,
    CycleVerdict,
    build_cycle_shape,
    read_cycle_shape,
)
from .read import (
    RunStatus,
    SFNAccessDenied,
    SFNNoExecutions,
    SFNThrottled,
)
from .registry import (
    CADENCE_SKIP_MARKER_STAGES,
    PENDING_DEFINITION_STAGES,
    PIPELINE_STAGE_ORDER,
    RETIRING_DEFINITION_STAGES,
    SKIP_TERMINALS,
    SUPERSEDED_STAGES,
    declared_skip_stages_for,
    pending_definition_stages_for,
    retiring_definition_stages_for,
    skip_terminals_for,
    stage_order_for,
    superseded_stages_served,
)
from .roles import CADENCE_ROLES, RECOVERY_ROLES
from .work import (
    UndeclaredPipeline,
    WorkOutcome,
    WorkVerdict,
    classify_work,
    entered_states_from_history,
    read_work_outcome,
)

__all__ = [
    "CONTRIBUTING_ROLES",
    "MARKER_PREFIX",
    "augment_marker",
    "decode_marker",
    "marker_key",
    "merge_cycle_shape",
    "read_marker",
    "CoverageSweep",
    "CycleExecution",
    "CycleShape",
    "CycleVerdict",
    "RowState",
    "StageRow",
    "build_cycle_shape",
    "publish_sweep",
    "read_coverage_sweep",
    "read_cycle_shape",
    "render_rows",
    "sweep_coverage",
    "CADENCE_ROLES",
    "CADENCE_SKIP_MARKER_STAGES",
    "PENDING_DEFINITION_STAGES",
    "PIPELINE_STAGE_ORDER",
    "RETIRING_DEFINITION_STAGES",
    "SUPERSEDED_STAGES",
    "SKIP_TERMINALS",
    "UndeclaredPipeline",
    "WorkOutcome",
    "WorkVerdict",
    "RECOVERY_ROLES",
    "RunStatus",
    "SFNAccessDenied",
    "SFNNoExecutions",
    "SFNThrottled",
    "classify_work",
    "entered_states_from_history",
    "read_work_outcome",
    "declared_skip_stages_for",
    "pending_definition_stages_for",
    "retiring_definition_stages_for",
    "superseded_stages_served",
    "skip_terminals_for",
    "stage_order_for",
]
