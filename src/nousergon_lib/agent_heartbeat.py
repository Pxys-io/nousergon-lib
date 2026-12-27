"""The agent heartbeat and the structured log line: one record format and its one writer, whatever
the model, harness or runtime (moved from praxis ``praxis/heartbeat.py`` and ``praxis.telemetry.log``
so that every agent runtime, not only Praxis, writes them through one shared module).

Every agent that works (a runner's claim and its steps; an interactive session and its
sub-agents) writes the same small record, overwritten in place, one object per agent:

    <destination><UTC date>/<harness>/<session_id>/<agent_id or "main">.json

``destination`` is a URL from the operator's configuration: ``s3://bucket/prefix/`` or
``file:///dir/``. The reader takes the object's modification time as the heartbeat, never the
writer's clock. Statuses are ``working``, ``idle`` (a turn ended) and ``ended``. A session's
record names its thread (``thread_id``, from the harness envelope) and the work item it serves
(``request_ref``: the request it last took on as work); a sub-agent's names the work item its
session served when it started, so a reader can say which agent works on what.

``send`` never raises; a write that keeps failing shows to the reader as the agent's row going stale.
"""
from __future__ import annotations

import json
import os
import re
import sys
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

#: Raw JSON: the records this writes and the hook events harnesses send, both open-ended
#: objects read field by field with a type check at each use.
Json = dict[str, Any]  # pyright: ignore[reportExplicitAny]  # raw JSON records and hook events
JsonMap = Mapping[str, Any]  # pyright: ignore[reportExplicitAny]  # raw JSON records and hook events
UTC = timezone.utc  # noqa: UP017 - datetime.UTC is 3.11+; hooks load this file under 3.9

SCHEMA_VERSION = 1
STATUSES = ("working", "idle", "ended")
DOING_MAX = 160
#: ``some-repo-I12``, ``some-repo-PR3``, ``some-repo#12``, or an alias from config ``alias#12``.
_REF = re.compile(r"\b([a-z][a-z0-9-]*[a-z0-9])(?:-(I|PR)|#)(\d+)\b")
#: Long opaque runs (tokens, keys, hashes) never leave the machine.
_OPAQUE = re.compile(r"[A-Za-z0-9_\-+/=]{32,}")


def log(run_id: str, step: str, outcome: str, source: str) -> None:
    """One structured line per key step, on stderr: what ran, on what, the outcome, the source.
    Never content, never a secret."""
    print(json.dumps({"run_id": run_id, "step": step, "outcome": outcome, "source": source}),
          file=sys.stderr, flush=True)


def iso(when: datetime) -> str:
    return when.astimezone(UTC).isoformat(timespec="seconds")


def scrub(text: object, limit: int) -> str:
    """Pure. ``text`` on one line, opaque runs redacted, at most ``limit`` characters."""
    line = _OPAQUE.sub("[redacted]", " ".join(str(text or "").split()))
    return line if len(line) <= limit else line[:limit - 1] + "…"


def clip(text: object) -> str:
    """Pure. The first non-empty line, opaque runs redacted, at most ``DOING_MAX`` characters."""
    return scrub(next((ln for ln in str(text or "").splitlines() if ln.strip()), ""), DOING_MAX)


def issue_ref(text: object, aliases: Mapping[str, str] | None = None) -> str:
    """Pure. The first issue or pull request named in ``text`` as ``repo#N``: a hyphenated name,
    or an alias the operator configured."""
    aliases = aliases or {}
    for name, _, num in _REF.findall(str(text or "")):
        name = aliases.get(name, name)
        if name and "-" in name:
            return f"{name}#{num}"
    return ""


def _part(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]", "_", value)[:80] or "unknown"


def record(*, harness: str, session_id: str, status: str, at: datetime, started_at: str = "",
           agent_id: str = "", agent_type: str = "", model: str = "", host: str = "", repo: str = "",
           doing: str = "", step: str = "", ref: str = "", url: str = "", thread_id: str = "",
           request_ref: str = "") -> Json:
    """Pure. The one heartbeat record."""
    if status not in STATUSES or not harness or not session_id:
        raise ValueError("a heartbeat needs a harness, a session and a known status")
    return {"schema_version": SCHEMA_VERSION, "harness": harness, "session_id": session_id,
            "agent_id": agent_id, "kind": "sub-agent" if agent_id else "session", "agent_type": agent_type,
            "model": model, "host": host, "repo": repo, "status": status, "doing": clip(doing), "step": step,
            "issue_ref": ref, "url": url, "thread_id": thread_id, "request_ref": request_ref,
            "started_at": started_at or iso(at), "at": iso(at)}


def key(rec: JsonMap) -> str:
    """Pure. The record's path under its destination."""
    where = (str(rec["at"])[:10], _part(str(rec["harness"])), _part(str(rec["session_id"])))
    return "/".join((*where, _part(str(rec["agent_id"])) if rec["agent_id"] else "main")) + ".json"


# ---- the writer ----------------------------------------------------------------------------------

def send(rec: JsonMap, destination: str) -> str:
    """Write one record to ``destination``; ``ok`` or ``refused: <why>``. Never raises."""
    body = json.dumps(rec, separators=(",", ":")).encode()
    try:
        if destination.startswith("file://"):
            path = Path(destination[len("file://"):]) / key(rec)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(body)
            return "ok"
        if not destination.startswith("s3://"):
            return "refused: unsupported destination"
        bucket, _, prefix = destination[len("s3://"):].partition("/")
        return _s3_put(bucket, prefix + key(rec), body)
    except Exception as exc:  # noqa: BLE001 - an outcome, never an exception
        return f"refused: {type(exc).__name__}: {str(exc)[:200]}"


def _s3_put(bucket: str, name: str, body: bytes) -> str:  # pragma: no cover - live
    try:
        import boto3  # pyright: ignore[reportMissingTypeStubs]  # boto3 ships no inline types.
        from botocore.config import Config  # pyright: ignore[reportMissingTypeStubs]  # nor botocore.
    except ImportError:
        import subprocess
        import tempfile
        with tempfile.NamedTemporaryFile("wb", suffix=".json", delete=False) as f:
            f.write(body)
        try:
            # A hook loads this file by path without the package: the AWS CLI on PATH is its
            # writer when boto3 is absent (the box's and the laptop's own CLI, never a shell).
            argv = ["aws", "s3api", "put-object", "--bucket", bucket, "--key", name, "--body",
                    f.name, "--content-type", "application/json"]
            done = subprocess.run(argv, capture_output=True, text=True,  # noqa: S603 - fixed argv, no shell
                                  timeout=30, check=False)
        finally:
            os.unlink(f.name)
        return "ok" if done.returncode == 0 else f"refused: {done.stderr.strip()[:200]}"
    config = Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2})
    client = boto3.client("s3", config=config)  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]  # untyped SDK
    client.put_object(Bucket=bucket, Key=name, Body=body,  # pyright: ignore[reportUnknownMemberType]  # untyped SDK
                      ContentType="application/json")
    return "ok"
