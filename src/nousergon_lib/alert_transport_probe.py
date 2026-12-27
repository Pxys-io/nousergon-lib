"""The synthetic alert that a probe of the alert transport sends, and the nonce that tells its own from others."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone


def synthetic_detail(
    *, origin: str, source_suffix: str, nonce: str, extra_body: str = ""
) -> dict[str, object]:
    """A schema-valid `nousergon.alert.v1` detail, marked synthetic.

    Deliberately hand-built rather than imported from `krepis.fleet_events`:
    this probe must keep working when the krepis install on the probed
    substrate is the thing that is broken, and a liveness probe sharing a
    failure mode with the path it probes is not a probe.
    """
    return {
        "schema_version": 1,
        "occurred_at": datetime.now(timezone.utc).isoformat(),
        "origin": origin,
        "source": f"{origin}/{source_suffix}",
        "severity": "info",
        "severity_raw": "info",
        "body": (
            f"[SYNTHETIC LIVENESS PROBE - no action] alert transport liveness "
            f"nonce={nonce} identity={source_suffix} {extra_body}".rstrip()
        ),
        "dedup_key": None,
        # None is the v1 contract's "this producer tracks no condition" — NOT
        # "the condition is open". A synthetic probe must never look like an
        # open incident to the drain.
        "state": None,
        "identity_key": f"{origin}/{source_suffix}",
        "channels": None,
        "disable_notification": True,
        "runtime": {"lambda_function_name": None, "hostname": None},
    }


def new_nonce() -> str:
    return uuid.uuid4().hex[:12]
