"""The ``pipeline_role`` vocabulary — one classification, fleet-wide.

Every Step Functions execution carries a ``pipeline_role`` on its input JSON,
and consumers filter executions to a set of roles to read a pipeline's current
state. Producers mint roles, consumers import these sets, and a producer's
contract test fails on a role outside :data:`ALL_ROLES`. An unknown role raises
nowhere: filtering skips it silently.

A missing role is legitimate — untagged manual runs are common — so only a
non-empty role outside :data:`ALL_ROLES` is a violation.
"""

from __future__ import annotations

# Cron-triggered first-try runs; these ARE the cycle.
CADENCE_ROLES = frozenset({"weekly", "daily", "eod"})

# Ad-hoc executions that may COMPLETE a cadence cycle whose scheduled run
# failed, so a consumer may let one clear a failed cadence verdict. The weekly
# rerun script sets ``watch-rerun``; ``recovery`` is for any other recovery. A
# rerun that re-submits a failed execution's own input keeps the role it had.
RECOVERY_ROLES = frozenset({"watch-rerun", "recovery"})


__all__ = [
    "CADENCE_ROLES",
    "RECOVERY_ROLES",
]
