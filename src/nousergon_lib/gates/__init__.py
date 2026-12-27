"""The clauses of a gate, and the words of a phase ladder.

A gate reads; it never runs. A clause is met, unmet or unmeasurable, and unmeasurable is never met. The clauses
themselves, the gate's reading and the ladder document belong to the repository that owns the thing being graded.

:mod:`.report` (a daily accountability report) and :mod:`.tracker` (the rolling issue that it posts through) are
imported by path.
"""

from __future__ import annotations

from nousergon_lib.gates.clause import (
    CLAUSE_FUNCTION_PREFIX,
    CLAUSE_MEMBER_RANK,
    Clause,
    ClauseMisconfiguredError,
    clause_member_status,
    contained,
    unmeasurable,
)
from nousergon_lib.gates.faults import FAULT_OUTCOME_INDUCED
from nousergon_lib.gates.keys import LADDER_KEY
from nousergon_lib.gates.ladder import LADDER_CONSOLE_STATE, LADDER_SCHEMA_VERSION, LADDER_STATES

__all__ = [
    "CLAUSE_FUNCTION_PREFIX",
    "CLAUSE_MEMBER_RANK",
    "FAULT_OUTCOME_INDUCED",
    "LADDER_CONSOLE_STATE",
    "LADDER_KEY",
    "LADDER_SCHEMA_VERSION",
    "LADDER_STATES",
    "Clause",
    "ClauseMisconfiguredError",
    "clause_member_status",
    "contained",
    "unmeasurable",
]
