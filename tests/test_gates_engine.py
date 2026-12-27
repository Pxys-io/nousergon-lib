"""The gate engine's invariants — the ones paid for in incidents.

Every test here grades a property that a well-intentioned refactor would
otherwise be free to break: no-data is never green, an access failure is never
a finding about a producer, and a clause that raises never darkens the ladder.
"""

from __future__ import annotations

import pytest

from nousergon_lib.gates import (
    CLAUSE_MEMBER_RANK,
    LADDER_CONSOLE_STATE,
    LADDER_STATES,
    Clause,
    ClauseMisconfiguredError,
    clause_member_status,
    contained,
    unmeasurable,
)

# --------------------------------------------------------------------------
# Clause state machine
# --------------------------------------------------------------------------


def test_unmeasurable_is_never_met():
    clause = unmeasurable("x", "x holds", "the bucket said AccessDenied")
    assert clause.met is False
    assert clause.unmeasurable is True
    assert clause_member_status(clause) == "UNMEASURABLE"


def test_unmeasurable_ranks_worse_than_unmet():
    # "we could not read this" must never render better than "it said no".
    assert CLAUSE_MEMBER_RANK["UNMEASURABLE"] > CLAUSE_MEMBER_RANK["UNMET"]
    assert CLAUSE_MEMBER_RANK["UNMET"] > CLAUSE_MEMBER_RANK["MET"]


def test_clause_to_dict_carries_the_console_four_fields():
    clause = Clause(
        "a", "a holds", True, "read", ("k1", "k0"), phase="data-phase0", source="descriptor", as_of="2026-09-14"
    )
    payload = clause.to_dict()
    assert payload["evidence"] == ["k0", "k1"]
    assert payload["phase"] == "data-phase0"
    assert payload["source"] == "descriptor"
    assert payload["as_of"] == "2026-09-14"


# --------------------------------------------------------------------------
# Containment
# --------------------------------------------------------------------------


def test_contained_turns_a_raising_clause_into_unmeasurable():
    @contained
    def _clause_boom():
        raise RuntimeError("NoRegionError")

    clause = _clause_boom()
    assert clause.unmeasurable is True
    assert clause.met is False
    assert "RuntimeError" in clause.detail
    assert clause.name == "boom"


def test_contained_reraises_a_misconfigured_clause():
    @contained
    def _clause_bad_args():
        raise ClauseMisconfiguredError("minimum > maximum")

    with pytest.raises(ClauseMisconfiguredError):
        _clause_bad_args()


# --------------------------------------------------------------------------
# Ladder
# --------------------------------------------------------------------------


def test_every_ladder_state_declares_a_console_rendering():
    assert set(LADDER_STATES) == set(LADDER_CONSOLE_STATE)
    # The one that matters: no reading renders green.
    assert LADDER_CONSOLE_STATE["UNMEASURED"] == "UNREPORTED"
    assert LADDER_CONSOLE_STATE["UNMEASURABLE"] == "FAILED"
