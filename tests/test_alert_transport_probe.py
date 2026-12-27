"""The synthetic alert and its nonce."""

from __future__ import annotations

from nousergon_lib import alert_transport_probe as atp


def test_synthetic_detail_declares_no_condition():
    """`state=None` is the v1 contract's "this producer tracks no condition" —
    a synthetic probe must never look like an open incident to the drain."""
    detail = atp.synthetic_detail(origin="alert-transport-liveness", source_suffix="x", nonce="abc123")
    assert detail["state"] is None
    assert detail["severity"] == "info"
    assert "SYNTHETIC LIVENESS PROBE" in detail["body"]
    assert "abc123" in detail["body"]


def test_new_nonce_is_short_and_unique():
    a, b = atp.new_nonce(), atp.new_nonce()
    assert a != b
    assert len(a) == 12
