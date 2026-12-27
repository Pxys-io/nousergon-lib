"""The states of a phase ladder (one row per phase), and how each renders on a console."""

from __future__ import annotations

from collections.abc import Iterable

__all__ = [
    "LADDER_CONSOLE_STATE",
    "LADDER_SCHEMA_VERSION",
    "LADDER_STATES",
]

LADDER_SCHEMA_VERSION = "phase_ladder.v1"

#: The closed set of ladder states.
#:
#: * ``MET`` / ``UNMET``   — the gate was read and answered.
#: * ``UNMEASURED``        — no clause list is registered, or the gate has no
#:                           clauses. Nothing has ever measured this phase.
#: * ``UNMEASURABLE``      — the reading itself failed. Red, never folded into
#:                           ``UNMET``: "it says no" and "I could not ask" are
#:                           different facts, and the second is about us.
#: * ``OUT_OF_ORDER``      — a later phase is being graded while an earlier
#:                           phase's gate is not met.
LADDER_STATES: tuple[str, ...] = ("MET", "UNMET", "UNMEASURED", "UNMEASURABLE", "OUT_OF_ORDER")

#: How a ladder state renders on the fleet console, in that surface's own
#: vocabulary. ``UNMEASURED`` maps to ``UNREPORTED``, which counts against the
#: transparency gap whose objective is zero: a phase nobody can read is
#: unobserved, not healthy. ``UNMEASURABLE`` and ``OUT_OF_ORDER`` both map to
#: ``FAILED``: one is an access fault, the other an invariant breach, but
#: neither is a slow phase or a plain shortfall.
LADDER_CONSOLE_STATE: dict[str, str] = {
    "MET": "HEALTHY",
    "UNMET": "DEGRADED",
    "UNMEASURED": "UNREPORTED",
    "UNMEASURABLE": "FAILED",
    "OUT_OF_ORDER": "FAILED",
}


def _check_ladder_console_coverage(states: Iterable[str], console_map: dict[str, str]) -> None:
    """Refuse a ladder state with no declared console rendering.

    A plain function, not a module-level ``assert``: ``assert`` is compiled out
    under ``python -O``, and this guard stops a ladder state reaching a console
    surface with no declared rendering.
    """
    gap = set(states) - set(console_map)
    if gap:
        raise ValueError(
            f"LADDER_CONSOLE_STATE is missing {sorted(gap)} — every ladder state must declare how "
            "it renders before it can reach a surface."
        )


_check_ladder_console_coverage(LADDER_STATES, LADDER_CONSOLE_STATE)
