"""The agent heartbeat: the one record, its key, and the writer."""
import json
from datetime import datetime, timezone

import pytest

from nousergon_lib import agent_heartbeat as hb

UTC = timezone.utc

T0 = datetime(2026, 12, 8, 1, 40, tzinfo=UTC)


def test_a_record_has_one_shape_and_its_key_nests_agents_under_sessions():
    rec = hb.record(harness="h", session_id="s 1", status="working", at=T0, agent_id="a/7", doing="x\ny",
                    thread_id="t1", request_ref="r1")
    assert (rec["thread_id"], rec["request_ref"]) == ("t1", "r1")
    assert rec["kind"] == "sub-agent" and rec["doing"] == "x" and rec["at"] == "2026-12-08T01:40:00+00:00"
    assert hb.key(rec) == "2026-12-08/h/s_1/a_7.json"
    assert hb.key({**rec, "agent_id": ""}) == "2026-12-08/h/s_1/main.json"
    with pytest.raises(ValueError):
        hb.record(harness="h", session_id="s", status="busy", at=T0)


def test_opaque_runs_are_redacted_and_text_is_clipped():
    assert "[redacted]" in hb.clip("key " + "A" * 40)
    assert len(hb.clip("w " * 400)) == hb.DOING_MAX
    assert hb.issue_ref("step#3 only") == ""
    assert hb.issue_ref("fix some-repo-PR12, lib#3") == "some-repo#12"
    assert hb.issue_ref("fix lib#3", {"lib": "some-lib"}) == "some-lib#3"


def test_the_writer_reports_and_never_raises(tmp_path):
    rec = hb.record(harness="h", session_id="s", status="working", at=T0)
    assert hb.send(rec, f"file://{tmp_path}/") == "ok"
    assert json.loads((tmp_path / hb.key(rec)).read_text())["schema_version"] == hb.SCHEMA_VERSION
    assert hb.send(rec, "ftp://x/") == "refused: unsupported destination"


def test_log_is_one_structured_line_on_stderr(capsys):
    hb.log("run-1", "heartbeat", "ok", "praxis-lane")
    assert json.loads(capsys.readouterr().err) == {"run_id": "run-1", "step": "heartbeat", "outcome": "ok",
                                                   "source": "praxis-lane"}


def test_without_boto3_the_cli_writer_names_bucket_key_and_body(monkeypatch):
    import builtins
    import subprocess

    real_import = builtins.__import__

    def no_boto3(name, *args, **kw):
        if name.split(".")[0] in ("boto3", "botocore"):
            raise ImportError(name)
        return real_import(name, *args, **kw)

    seen = []

    def run(argv, **kw):
        seen.append(argv)
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(builtins, "__import__", no_boto3)
    monkeypatch.setattr(subprocess, "run", run)
    assert hb._s3_put("bkt", "pre/k.json", b"{}") == "ok"
    [argv] = seen
    assert argv[:3] == ["aws", "s3api", "put-object"]
    assert (argv[argv.index("--bucket") + 1], argv[argv.index("--key") + 1]) == ("bkt", "pre/k.json")
    assert "--body" in argv
