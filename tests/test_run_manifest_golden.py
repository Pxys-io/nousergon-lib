"""Golden-fixture contract tests for ``data_run_manifest.v1``.

``tests/test_run_manifest.py`` asserts the record's *semantics* field by field.
This module asserts its *bytes*: that the production writer path —
:func:`run_unit` through :class:`S3ManifestSink` — reproduces a manifest the
collector really wrote, byte-for-byte, at the key layout readers list.

Why bytes and not fields. ``nousergon-data``'s readers (the data gate's
evidence and exit-criteria passes, the completion check) parse these objects
out of S3, and a consumer pinned to an older lib reads manifests a newer one
wrote. A refactor that renames a key, drops an always-present field, changes
the status spelling, the timestamp format, the float rendering of
``cost_usd``, the serializer's key order or indent, or the
``{prefix}/{unit_id}/{trading_day}/{run_id}.json`` layout is a contract change
— and every one of those passes a field-by-field test written after it.

**Provenance of the fixtures** (``tests/fixtures/run_manifest/``). Each is a
real manifest the collector wrote to a data bucket under
``data_collection/runs/`` (fetched read-only on 2026-10-05), one per status:

* ``ok_D24.json``             — ``D24/2026-10-01/01M3WS6S6SAFC863RKA7AV78QW.json``
* ``not_applicable_D01.json`` — ``D01/2026-10-02/01M40XJVKT1V525TEZQVN3XVAK.json``
* ``failed_D02.json``         — ``D02/2026-10-02/01M40GE6V29Y40VMRZNVDG1QNE.json``

Manifests are run metadata only; nothing in them is a credential. They were
still scrubbed of deployment-identifying values before being committed to a
public repository — ``code_sha``, the EC2 instance id inside ``log_location``,
and each output's ``etag`` / ``version_id`` are replaced with synthetic values
of the same shape, and ``failed_D02.json``'s ``reason`` is shortened to its
head. Every key, status, nesting and type is exactly as written in production.
"""

from __future__ import annotations

import json
import pathlib

import pytest

FIXTURES = pathlib.Path(__file__).parent / "fixtures" / "run_manifest"

GOLDEN = {
    "ok": "ok_D24.json",
    "not_applicable": "not_applicable_D01.json",
    "failed": "failed_D02.json",
}

#: The keys every manifest carries, whatever its status and whatever the body
#: recorded. A literal on purpose: adding, removing or renaming one is a
#: contract change and must be made here, deliberately, in the same PR.
ALWAYS_PRESENT_KEYS = frozenset(
    {
        "schema_version",
        "run_id",
        "unit_id",
        "trigger",
        "trading_day",
        "calendar_date",
        "status",
        "reason",
        "started",
        "finished",
        "code_sha",
        "log_location",
        "inputs",
        "outputs",
        "rows_in",
        "rows_out",
        "rows_rejected",
        "cost_usd",
        "compute",
    }
)

#: Keys that appear only when the body recorded something under them.
OPTIONAL_KEYS = frozenset({"denominator", "excluded", "guards", "metrics", "reason_truncated_bytes"})

COMPUTE_KEYS = frozenset({"instance_type", "spot", "escalated_on_demand", "interruptions", "region"})

OUTPUT_KEYS = frozenset({"key", "etag", "schema_version", "rows_out", "bytes", "version_id", "version_capture"})

GUARD_KEYS = frozenset({"guard", "mode", "verdict", "detail", "key", "value", "baseline"})


def _golden_bytes(status: str) -> bytes:
    return (FIXTURES / GOLDEN[status]).read_bytes()


def _golden(status: str) -> dict:
    return json.loads(_golden_bytes(status).decode("utf-8"))


# ── the fixtures themselves ───────────────────────────────────────────────


@pytest.mark.parametrize("status", sorted(GOLDEN))
def test_each_golden_fixture_carries_exactly_the_contract_keys(status):
    golden = _golden(status)
    keys = set(golden)
    assert ALWAYS_PRESENT_KEYS <= keys
    assert keys - ALWAYS_PRESENT_KEYS <= OPTIONAL_KEYS
    assert set(golden["compute"]) == COMPUTE_KEYS
    for output in golden["outputs"]:
        assert set(output) == OUTPUT_KEYS
    for guard in golden.get("guards", []):
        assert set(guard) == GUARD_KEYS
