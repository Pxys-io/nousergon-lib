"""Run ids, and the commit that a run ran at."""

from __future__ import annotations

import datetime as dt
import subprocess

import pytest

from nousergon_lib import run_identity


def test_a_run_id_is_a_26_character_ulid():
    base = dt.datetime(2026, 9, 14, tzinfo=dt.timezone.utc)
    run_id = run_identity.new_run_id(base)
    assert len(run_id) == 26


def test_unset_env_reads_git_head_and_refuses_outside_a_checkout(tmp_path, monkeypatch):
    """With `NE_DATA_CODE_SHA` unset, the fallback is `git rev-parse HEAD` — and
    a directory git cannot answer for raises rather than recording a placeholder."""
    monkeypatch.delenv("NE_DATA_CODE_SHA", raising=False)

    repo = tmp_path / "repo"
    repo.mkdir()
    git = ["git", "-C", str(repo)]
    subprocess.run([*git, "init"], check=True, capture_output=True)
    subprocess.run(
        [*git, "-c", "user.name=Test", "-c", "user.email=test@example.com",
         "commit", "--allow-empty", "-m", "initial"],
        check=True,
        capture_output=True,
    )
    head = subprocess.run(
        [*git, "rev-parse", "HEAD"], check=True, capture_output=True, text=True
    ).stdout.strip()
    assert len(head) == 40
    assert run_identity.resolve_code_sha(cwd=str(repo)) == head

    empty = tmp_path / "not-a-repo"
    empty.mkdir()
    with pytest.raises(run_identity.CodeShaError, match="did not return a real sha"):
        run_identity.resolve_code_sha(cwd=str(empty))


def test_a_placeholder_from_the_environment_is_refused(monkeypatch):
    monkeypatch.setenv("NE_DATA_CODE_SHA", "0" * 40)
    with pytest.raises(run_identity.CodeShaError):
        run_identity.resolve_code_sha()


def test_the_environment_goes_before_git(monkeypatch):
    monkeypatch.setenv("NE_DATA_CODE_SHA", "b" * 40)
    assert run_identity.resolve_code_sha() == "b" * 40
