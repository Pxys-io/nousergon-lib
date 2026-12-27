"""The outcome of a fault record that excuses a failed run: an induced fault, and nothing else."""

from __future__ import annotations

__all__ = [
    "FAULT_OUTCOME_INDUCED",
]


#: The only outcome that excuses a failure. ``absorbed`` names a run that read
#: ``ok`` (never counted against anyone) and ``unreachable`` names no run at all.
FAULT_OUTCOME_INDUCED = "induced"
