"""Golden corpus for the fleet-wide risk-ratio drift tests.

`riskstats.sharpe_ratio` / `sortino_ratio` / `downside_deviation` are the fleet's
only implementation of these statistics. Consumers that cannot call them
directly (a vectorized 2-D sweep kernel, for one) keep a drift test that pins
their own output against the same series listed here.

This module is the LIBRARY end of that contract: it pins the library's answer on
every series, including the degenerate ones (zero volatility, no downside days,
n < 2), from values written out by hand from the definition rather than from a
lib call. A library change that moves any of these numbers fails here first, and
the consumer drift tests then say who else it moved.

Keep `CORPUS` byte-identical to the copies in the consumer drift tests (each
Crucible consumer that keeps `tests/test_riskstats_drift.py`).
"""

from __future__ import annotations

import pathlib


def test_no_file_in_this_repo_asks_for_the_downside_denominator() -> None:
    """The in-repo half of the guard against the retired n_down convention.

    It mirrors the same guard on the consumer side, with one difference: here
    NOTHING is exempt, tests included — which is why
    ``test_retired_downside_denominator_is_rejected`` above spells the retired
    name in pieces. There is no longer any legitimate use of the literal
    anywhere in this repo, so the guard needs no carve-out, and the last place
    the n_down arithmetic could have hidden is the library that used to own it.

    A per-call-site numeric test only catches the sites it already knows about;
    this catches the NEXT one. The fleet-wide half of the guard is the
    ``ValueError`` itself: the arithmetic is gone, so a call site in ANY repo
    fails loudly rather than silently computing the retired convention.
    """
    repo_root = pathlib.Path(__file__).resolve().parent.parent
    skip_dirs = {".git", ".venv", "venv", "build", "dist", "__pycache__",
                 "node_modules", ".worktrees"}
    # Spelled in pieces so this detector is not its own first offender.
    retired = "down" + "side"
    needles = (f'denominator="{retired}"', f"denominator='{retired}'")
    offenders = []
    for path in repo_root.rglob("*.py"):
        if any(part in skip_dirs for part in path.relative_to(repo_root).parts):
            continue
        text = path.read_text(encoding="utf-8", errors="replace")
        for i, line in enumerate(text.splitlines(), 1):
            stripped = line.lstrip()
            if stripped.startswith("#"):
                continue  # a comment may explain the variant it does not use
            if any(needle in line for needle in needles):
                offenders.append(f"{path.relative_to(repo_root)}:{i}")
    assert not offenders, (
        f'denominator="{retired}" is the retired n_down convention that was '
        'ruled against and then removed. Use denominator="full". Offenders: '
        + ", ".join(offenders)
    )
