"""Exercise Git's pre-push protocol with a local bare remote and real Gitleaks."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[1] / "src/nousergon_lib"
GIT = shutil.which("git") or pytest.fail("Git is required")
GITLEAKS = shutil.which("gitleaks")
KEY = "ghp_" + "aB2cD3eF4" * 4


def git(*args: str) -> str:
    return subprocess.check_output([GIT, *args], text=True).strip()


def commit(content: str, *, message: str = "update") -> str:
    Path("notes.txt").write_text(content + "\n")
    git("add", "notes.txt")
    git("commit", "-qm", message)
    return git("rev-parse", "HEAD")


def push(ref: str = "main", *, blocked: bool = False) -> str:
    result = subprocess.run([GIT, "push", "origin", ref], capture_output=True, text=True)
    assert KEY not in result.stderr + result.stdout
    assert result.returncode == int(blocked), result.stderr
    return result.stderr


@pytest.fixture(autouse=True)
def repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    git("init", "--bare", "-q", "remote")
    git("init", "-q", "-b", "main", "local")
    monkeypatch.chdir("local")
    git("config", "user.name", "Test")
    git("config", "user.email", "test@example.org")
    git("remote", "add", "origin", str(tmp_path / "remote"))
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    shutil.copy(PACKAGE / "pre-push", hooks)
    shutil.copy(PACKAGE / "publication.toml", hooks)
    shutil.copy(PACKAGE / "secrets.toml", hooks)
    git("config", "core.hooksPath", str(hooks))
    commit("clean")


@pytest.fixture
def rules(tmp_path: Path) -> Path:
    if not GITLEAKS or not shutil.which("jq"):
        pytest.skip("Requires Gitleaks and jq")
    return tmp_path / "hooks/secrets.toml"


def test_missing_shared_rules_block_push(rules: Path) -> None:
    rules.unlink()
    assert "Cannot read secrets.toml" in push(blocked=True)


def test_missing_gitleaks_blocks_push(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in ("git", "realpath", "cat", "mktemp", "rm"):
        (tmp_path / name).symlink_to(shutil.which(name) or pytest.fail(name))
    monkeypatch.setenv("PATH", str(tmp_path))
    assert "Gitleaks is missing" in push(blocked=True)


def test_invalid_rules_block_without_printing_input(rules: Path) -> None:
    rules.write_text(KEY)
    assert "failed to scan" in push(blocked=True)


def test_key_removed_before_push_still_blocks(rules: Path) -> None:
    first = commit(KEY, message=KEY)
    commit(KEY + "\nmore")
    commit("removed")
    assert f"github-pat\tnotes.txt\t1\t{first[:9]}" in push(blocked=True)


def test_new_branch_omits_remote_history_and_can_be_deleted(rules: Path) -> None:
    commit(KEY)
    git("push", "--no-verify", "origin", "main")
    git("checkout", "-qb", "topic")
    commit("clean")
    push("topic")
    push(":topic")


def test_known_remote_tip_is_excluded_without_a_tracking_ref(rules: Path) -> None:
    commit(KEY)
    git("push", "--no-verify", "origin", "main")
    git("update-ref", "-d", "refs/remotes/origin/main")
    commit("removed")
    push()


def test_publication_rules_only_apply_to_public_pushes(rules: Path) -> None:
    commit("see private-plans#12")  # gitleaks:allow, invented
    git("config", "nousergon.public", "true")
    assert "private-reference" in push(blocked=True)
    git("config", "--unset", "nousergon.public")
    push()


def test_local_hook_receives_original_arguments_and_input_and_can_refuse(rules: Path) -> None:
    hook = Path(".git/hooks/pre-push")
    hook.write_text('#!/bin/sh\necho "$@" > args\ncat > refs\nexit 1\n')
    hook.chmod(0o755)
    push(blocked=True)
    assert Path("args").read_text() == f"origin {git('remote', 'get-url', 'origin')}\n"
    assert Path("refs").read_text() == f"refs/heads/main {git('rev-parse', 'HEAD')} refs/heads/main {'0' * 40}\n"


def test_hook_installed_in_git_directory_does_not_chain_to_itself(rules: Path) -> None:
    Path(".git/hooks/pre-push").symlink_to(rules.with_name("pre-push"))
    git("config", "--unset", "core.hooksPath")
    push()


def test_repository_rule_and_baseline_survive_a_rewritten_commit(rules: Path) -> None:
    Path(".gitleaks.toml").write_text('[[rules]]\nid = "local-rule"\nregex = "restricted-word"\n')
    commit("restricted-word")
    assert "local-rule" in push(blocked=True)
    assert GITLEAKS
    subprocess.run(
        [GITLEAKS, "git", "--redact", "--exit-code", "0", "--report-path", ".gitleaks-baseline.json"],
        check=True,
    )
    git("commit", "--amend", "-qm", "rewritten")
    push()


def test_incomplete_baseline_blocks_clean_push(rules: Path) -> None:
    Path(".gitleaks-baseline.json").write_text('[{"RuleID": "partial"}]')
    assert "Cannot read the scan report or baseline" in push(blocked=True)


def test_broken_repository_rules_link_blocks_push(rules: Path) -> None:
    Path(".gitleaks.toml").symlink_to("missing")
    assert "Cannot read .gitleaks.toml" in push(blocked=True)
