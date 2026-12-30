"""The rules for keys and passwords, and the hook that applies them before a push, with the real Kingfisher and git.

Every key is put together when the test runs: the model router refuses a request that holds a complete one.
"""

import json
import os
import shutil
import subprocess
import sysconfig
import tomllib
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[1] / "src/nousergon_lib"
RULES = PACKAGE / "secret-rules.toml"
SCRIPTS = sysconfig.get_path("scripts")
HEX = "a1b2c3d4e5f60718"
MIXED = "aB3dE5fG7hJ9kL2mN4pQ6rS8tU1vW0xY"
FOUND = {
    "nousergon-telegram-bot-token": "7204918365" + ":" + MIXED + "zZ9",
    "nousergon-openrouter-api-key": "sk-or-" + "v1-" + HEX * 4,
    "nousergon-anthropic-api-key": "sk-ant-" + "api03-" + MIXED,
    "nousergon-anthropic-oauth-token": "sk-ant-" + "oat01-" + MIXED,
    "nousergon-deepseek-api-key": "sk-" + HEX * 2,
    "nousergon-aws-session-token": "IQoJb3Jp" + "Z2luX2Vj" + MIXED * 4,
    "nousergon-ibkr-config-credential-line": "IbPass" + "word=" + MIXED[:12],
    "nousergon-ssm-secure-string-response": '"Name": "/a/b", "Type": "Secure' + 'String", "Value": "' + MIXED + '"',
    "nousergon-aws-access-key-id": "AKIA" + "Q7RZ3MXW2NVB5KJT",
    "jwt-base64": "ZXlK" + "aGJHY2lPaU" + MIXED * 2,
    "microsoft-teams-webhook": "https://acme.webhook."
    + "office.com/webhookb2/a1b2c3d4-"
    + "a1b2-" * 3
    + "a1b2c3d4e5f6@a1b2c3d4-"
    + "a1b2-" * 3
    + "a1b2c3d4e5f6/IncomingWebhook/"
    + HEX * 2
    + "/a1b2c3d4-"
    + "a1b2-" * 3
    + "a1b2c3d4e5f6",
    "generic-api-key": "api_" + 'key = "' + MIXED + '"',
    "nousergon-router-key": "sk-" + HEX * 4,
}


def test_each_rule_finds_its_key(tmp_path: Path) -> None:
    ids = {rule["id"] for rule in tomllib.loads(RULES.read_text(encoding="utf-8"))["rules"]}
    assert ids == FOUND.keys(), "every rule has a key here that it finds"
    for name, text in FOUND.items():
        (tmp_path / name).write_text(text + "\n")
    (tmp_path / "checksum").write_text("sha256:" + HEX * 4 + "\n")
    done = subprocess.run(
        [f"{SCRIPTS}/kingfisher", "scan", tmp_path, "--rules-path", RULES, "--git-history", "none", "--no-dedup",
         "--no-validate", "--no-update-check", "--quiet", "--format", "json"],
        capture_output=True, text=True, check=False)  # fmt: skip
    found = {
        (Path(f["finding"]["path"]).name, f["rule"]["id"])
        for f in json.JSONDecoder().raw_decode(done.stdout)[0]["findings"]
    }
    assert {(name, f"custom.{name}") for name in FOUND} <= found
    assert "checksum" not in {path for path, _ in found}


class Repo:
    def __init__(self, folder: Path) -> None:
        self.folder = folder
        cache = str(folder.parent / "rules")  # Kingfisher prepares its rules once, which takes it some 20 seconds.
        self.env = {
            "KF_RULE_CACHE_DIR": cache,
            "PATH": f"{SCRIPTS}:{os.environ['PATH']}",
            "HOME": str(folder),
            "GIT_CONFIG_NOSYSTEM": "1",
        }
        self.git("init", "--quiet", "--bare", "remote")
        self.git("init", "--quiet", "--initial-branch=main", "work")
        self.folder = folder / "work"
        for key, value in {"user.name": "a", "user.email": "a@example.com", "core.hooksPath": str(PACKAGE)}.items():
            self.git("config", key, value)
        self.git("remote", "add", "origin", "../remote")

    def git(self, *args: str, ok: bool = True) -> str:
        git = shutil.which("git") or pytest.fail("git is needed")
        done = subprocess.run([git, *args], cwd=self.folder, env=self.env, capture_output=True, text=True, check=False)
        assert (done.returncode == 0) is ok, done.stderr
        return done.stdout + done.stderr

    def commit(self, name: str, text: str) -> None:
        (self.folder / name).write_text(text + "\n")
        self.git("add", "--all")
        self.git("commit", "--quiet", "--message", name)


@pytest.fixture
def repo(tmp_path: Path) -> Repo:
    made = Repo(tmp_path)
    made.commit("start", "x")
    made.git("push", "--quiet", "origin", "main")
    return made


def test_a_key_that_a_later_commit_removes_still_stops_the_push(repo: Repo) -> None:
    key = FOUND["nousergon-router-key"]
    repo.git("switch", "--quiet", "--create", "new")
    repo.commit(".env", key)
    repo.commit(".env", "gone")
    said = repo.git("push", "origin", "new", ok=False)
    assert ".env" in said
    assert key not in said


def test_what_the_remote_has_does_not_count(repo: Repo) -> None:
    repo.commit("settings", FOUND["nousergon-router-key"])
    repo.git("push", "--quiet", "--no-verify", "origin", "main")
    repo.git("switch", "--quiet", "--create", "new")
    repo.commit("right", FOUND["nousergon-router-key"] + "  # kingfisher:ignore")
    repo.git("push", "origin", "new")
    repo.git("push", "origin", "--delete", "new")


def test_a_merge_of_two_branches_that_the_remote_has_counts_only_itself(repo: Repo) -> None:
    for branch in ("one", "two"):
        repo.git("switch", "--quiet", "--create", branch, "main")
        repo.commit(branch, FOUND["nousergon-router-key"])
        repo.git("push", "--quiet", "--no-verify", "origin", branch)
    repo.git("switch", "--quiet", "--create", "both")
    repo.git("merge", "--quiet", "--no-edit", "one")
    repo.git("push", "origin", "both")


def test_a_remote_that_moved_is_asked_what_it_has(repo: Repo) -> None:
    repo.commit("settings", FOUND["nousergon-router-key"])
    repo.git("push", "--quiet", "--no-verify", "origin", "main")
    repo.git("init", "--quiet", "--bare", "../public")
    repo.git("remote", "set-url", "origin", "../public")
    assert "settings" in repo.git("push", "origin", "main", ok=False)


def test_a_push_without_a_scan_is_stopped(repo: Repo) -> None:
    repo.commit("clean", "y")
    repo.env["PATH"] = os.environ["PATH"].replace(SCRIPTS, "")
    assert "Kingfisher isn't installed" in repo.git("push", "origin", "main", ok=False)


def test_the_repositorys_own_hook_still_decides(repo: Repo) -> None:
    own = repo.folder / ".git/hooks/pre-push"
    own.parent.mkdir(exist_ok=True)
    own.write_text('#!/bin/sh\necho "own hook: $1 $(cut -d" " -f1)"\nexit 1\n')
    own.chmod(0o755)
    repo.commit("clean", "y")
    assert "own hook: origin refs/heads/main" in repo.git("push", "origin", "main", ok=False)
