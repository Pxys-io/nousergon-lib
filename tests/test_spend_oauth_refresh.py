"""Tests for the sign-in refresh rules in :mod:`nousergon_lib.spend.claude_oauth`.

Every test uses invented tokens under pytest's temporary folder and a fake transport that counts refresh
requests, so nothing reaches the network and no token is printed. The assertions were checked against the
rules named in issue #973; in particular a refresh token that has already been replaced or spent must never
be sent again.

The three ``credentials.exists()`` guards (in ``refresh_if_needed``, ``track_login`` and the dry-run read)
were also tried as an always-false mutation. They are redundant with the read that follows (a missing file
still yields ``missing`` from ``_load_credentials`` in the refresh and dry-run paths, and ``None`` from the
``OSError`` path in ``track_login``), so no test can distinguish that mutation.
"""

from __future__ import annotations

import fcntl
import json
import os
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from nousergon_lib.spend import claude_oauth
from nousergon_lib.spend.claude_oauth import SignInError
from nousergon_lib.spend.models import ClaudeOAuthSource

NOW = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)
EXPIRED = NOW - timedelta(hours=1)
FRESH = NOW + timedelta(hours=1)
NEAR_EXPIRY = NOW + timedelta(minutes=5)

OLD_ACCESS = "invented-old-access"
OLD_REFRESH = "invented-old-refresh"
NEW_ACCESS = "invented-new-access"
NEW_REFRESH = "invented-new-refresh"


class FakeTransport:
    """A transport that records every request and counts refreshes; it never opens a socket."""

    def __init__(self, refresh_reply: claude_oauth.Reply | None = None, usage_reply: claude_oauth.Reply | None = None):
        self.requests: list[object] = []
        self.refresh_calls = 0
        self.usage_calls = 0
        self._refresh_reply = refresh_reply or refresh_reply_for({})
        self._usage_reply = usage_reply or claude_oauth.Reply(200, b'{"usage": {}}')

    def __call__(self, request: object, timeout: float) -> claude_oauth.Reply:
        self.requests.append(request)
        url = getattr(request, "full_url")
        if url == claude_oauth.TOKEN_URL:
            self.refresh_calls += 1
            return self._refresh_reply
        if url == claude_oauth.USAGE_URL:
            self.usage_calls += 1
            return self._usage_reply
        raise AssertionError("request to an unexpected URL")


def refresh_reply_for(payload: dict[str, object]) -> claude_oauth.Reply:
    body: dict[str, object] = {
        "access_token": NEW_ACCESS,
        "refresh_token": NEW_REFRESH,
        "expires_in": 3600,
    }
    body.update(payload)
    return claude_oauth.Reply(200, json.dumps(body).encode())


def make_source(home: Path, *, login_reset_at: datetime | None = None, timeout_seconds: float = 0.5) -> ClaudeOAuthSource:
    return ClaudeOAuthSource(
        home=str(home),
        client_id="00000000-0000-4000-8000-000000000000",
        timeout_seconds=timeout_seconds,
        login_reset_at=login_reset_at,
    )


def write_credentials(
    home: Path,
    *,
    access: object = OLD_ACCESS,
    refresh: object = OLD_REFRESH,
    expires_at: datetime | None = EXPIRED,
    scopes: list[str] | None = None,
    include_refresh: bool = True,
) -> Path:
    credentials = claude_oauth.credentials_path(str(home))
    credentials.parent.mkdir(parents=True, exist_ok=True)
    oauth: dict[str, object] = {"accessToken": access}
    if expires_at is not None:
        oauth["expiresAt"] = int(expires_at.timestamp() * 1000)
    if include_refresh:
        oauth["refreshToken"] = refresh
    if scopes is not None:
        oauth["scopes"] = scopes
    credentials.write_text(json.dumps({"claudeAiOauth": oauth}), encoding="utf-8")
    os.chmod(credentials, 0o600)
    return credentials


def read_oauth(credentials: Path) -> dict[str, object]:
    data = json.loads(credentials.read_text(encoding="utf-8"))
    return data["claudeAiOauth"]


def write_backoff(credentials: Path, record: dict[str, object]) -> None:
    claude_oauth.backoff_path(credentials).write_text(json.dumps(record), encoding="utf-8")


def fail_credentials_saves(
    monkeypatch: pytest.MonkeyPatch, credentials: Path, exception: BaseException, *, always: bool
) -> None:
    """Make the next save of the credential file raise ``exception``; other writes still succeed."""
    original = claude_oauth._finish_write
    calls = {"count": 0}

    def flaky(fd: int, tmp: str, path: Path, data: object) -> None:
        if Path(path) == credentials:
            calls["count"] += 1
            if always or calls["count"] == 1:
                os.close(fd)
                Path(tmp).unlink(missing_ok=True)
                raise exception
        original(fd, tmp, path, data)

    monkeypatch.setattr(claude_oauth, "_finish_write", flaky)


def test_refresh_counts_one_request_and_rotates_both_tokens(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED)
    transport = FakeTransport()

    refreshed, warning = claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert (refreshed, warning) == (True, None)
    assert transport.refresh_calls == 1
    saved = read_oauth(credentials)
    assert saved["accessToken"] == NEW_ACCESS
    assert saved["refreshToken"] == NEW_REFRESH


def test_rejected_token_after_another_process_refresh_sends_nothing_before_lock(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, access=NEW_ACCESS, refresh=NEW_REFRESH, expires_at=EXPIRED)
    before = credentials.read_bytes()
    transport = FakeTransport()
    lock = open(claude_oauth.lock_path(credentials), "ab")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        source = make_source(tmp_path, timeout_seconds=0.02)
        refreshed, warning = claude_oauth.refresh_if_needed(
            source, NOW, transport=transport, rejected_token=OLD_ACCESS
        )
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()

    assert (refreshed, warning) == (False, None)
    assert transport.refresh_calls == 0
    assert credentials.read_bytes() == before


def test_rejected_token_after_another_process_refresh_sends_nothing_under_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credentials = write_credentials(tmp_path, access=OLD_ACCESS, refresh=OLD_REFRESH, expires_at=EXPIRED)
    replacement = json.dumps(
        {"claudeAiOauth": {"accessToken": NEW_ACCESS, "refreshToken": NEW_REFRESH, "expiresAt": 0}}
    ).encode()
    original_lock = claude_oauth.sign_in_lock

    @contextmanager
    def lock_after_replacement(path: Path, wait_seconds: float):
        path.write_bytes(replacement)
        with original_lock(path, wait_seconds):
            yield

    monkeypatch.setattr(claude_oauth, "sign_in_lock", lock_after_replacement)
    transport = FakeTransport()

    refreshed, warning = claude_oauth.refresh_if_needed(
        make_source(tmp_path), NOW, transport=transport, rejected_token=OLD_ACCESS
    )

    assert (refreshed, warning) == (False, None)
    assert transport.refresh_calls == 0
    assert credentials.read_bytes() == replacement


def test_refresh_succeeds_when_first_save_fails_and_second_succeeds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED)
    fail_credentials_saves(monkeypatch, credentials, OSError("invented disk failure"), always=False)
    transport = FakeTransport()

    refreshed, warning = claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert (refreshed, warning) == (True, None)
    assert transport.refresh_calls == 1
    assert read_oauth(credentials)["accessToken"] == NEW_ACCESS


def test_keyboard_interrupt_during_first_save_still_saves_and_reraises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED)
    fail_credentials_saves(monkeypatch, credentials, KeyboardInterrupt(), always=False)
    transport = FakeTransport()

    with pytest.raises(KeyboardInterrupt):
        claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert transport.refresh_calls == 1
    saved = read_oauth(credentials)
    assert saved["accessToken"] == NEW_ACCESS
    assert saved["refreshToken"] == NEW_REFRESH


def test_two_failed_saves_mark_spent_token_and_later_call_warns_without_resending(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    credentials = write_credentials(tmp_path, expires_at=NEAR_EXPIRY)
    fail_credentials_saves(monkeypatch, credentials, OSError("invented disk failure"), always=True)
    transport = FakeTransport()
    source = make_source(tmp_path)

    with pytest.raises(SignInError) as first:
        claude_oauth.refresh_if_needed(source, NOW, transport=transport)
    assert first.value.kind == "refused"
    assert transport.refresh_calls == 1
    marker = json.loads(claude_oauth.backoff_path(credentials).read_text(encoding="utf-8"))
    assert marker["needs_sign_in"] is True

    refreshed, warning = claude_oauth.refresh_if_needed(source, NOW, transport=transport)

    assert refreshed is False
    assert warning == claude_oauth._SAVE_FAILED_MESSAGE
    assert transport.refresh_calls == 1


def test_deferred_refresh_warns_while_access_token_still_works(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=NEAR_EXPIRY)
    write_backoff(credentials, {"failures": 2, "next_attempt_at": (NOW + timedelta(hours=1)).isoformat()})
    transport = FakeTransport()

    refreshed, warning = claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert refreshed is False
    assert warning is not None and "deferred" in warning
    assert transport.refresh_calls == 0


def test_deferred_refresh_raises_deferred_when_access_token_has_ended(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED)
    write_backoff(credentials, {"failures": 2, "next_attempt_at": (NOW + timedelta(hours=1)).isoformat()})
    transport = FakeTransport()

    with pytest.raises(SignInError) as raised:
        claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert raised.value.kind == "deferred"
    assert transport.refresh_calls == 0


@pytest.mark.parametrize(
    "answer_scope",
    [None, ""],
    ids=["no-scope", "empty-scope"],
)
def test_absent_or_empty_scope_keeps_stored_scopes(tmp_path: Path, answer_scope: object) -> None:
    stored = ["user:profile", "invented:scope"]
    credentials = write_credentials(tmp_path, expires_at=EXPIRED, scopes=stored)
    payload = {} if answer_scope is None else {"scope": answer_scope}
    transport = FakeTransport(refresh_reply=refresh_reply_for(payload))

    refreshed, warning = claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert (refreshed, warning) == (True, None)
    assert read_oauth(credentials)["scopes"] == stored


def test_present_scope_replaces_stored_scopes(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED, scopes=["old:scope"])
    transport = FakeTransport(refresh_reply=refresh_reply_for({"scope": "user:profile new:scope"}))

    refreshed, warning = claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert (refreshed, warning) == (True, None)
    assert read_oauth(credentials)["scopes"] == ["user:profile", "new:scope"]


@pytest.mark.parametrize(
    "refresh_token",
    [pytest.param(None, id="absent"), pytest.param("", id="empty"), pytest.param(123, id="not-a-string")],
)
def test_missing_or_unusable_refresh_token_raises_without_sending(tmp_path: Path, refresh_token: object) -> None:
    include = refresh_token is not None
    credentials = write_credentials(tmp_path, refresh=refresh_token, expires_at=EXPIRED, include_refresh=include)
    before = credentials.read_bytes()
    transport = FakeTransport()

    with pytest.raises(SignInError) as raised:
        claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)

    assert raised.value.kind == "no_refresh_token"
    assert transport.refresh_calls == 0
    assert credentials.read_bytes() == before


def test_missing_sign_in_file_raises_missing_on_refresh(tmp_path: Path) -> None:
    transport = FakeTransport()
    with pytest.raises(SignInError) as raised:
        claude_oauth.refresh_if_needed(make_source(tmp_path), NOW, transport=transport)
    assert raised.value.kind == "missing"
    assert transport.refresh_calls == 0


def test_missing_sign_in_file_raises_missing_in_dry_run(tmp_path: Path) -> None:
    transport = FakeTransport()
    with pytest.raises(SignInError) as raised:
        claude_oauth.read_usage(make_source(tmp_path), NOW, transport=transport, publish=False)
    assert raised.value.kind == "missing"
    assert transport.requests == []


def test_missing_sign_in_file_makes_track_login_return_none(tmp_path: Path) -> None:
    assert claude_oauth.track_login(make_source(tmp_path), NOW) is None


def test_dry_run_after_failed_save_warns_while_access_token_still_works(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=FRESH)
    write_backoff(
        credentials,
        {"needs_sign_in": True, "cred_mtime_ns": credentials.stat().st_mtime_ns},
    )
    before = credentials.read_bytes()
    transport = FakeTransport()

    usage = claude_oauth.read_usage(make_source(tmp_path), NOW, transport=transport, publish=False)

    assert usage.warning == claude_oauth._SAVE_FAILED_MESSAGE
    assert transport.refresh_calls == 0
    assert transport.usage_calls == 1
    assert credentials.read_bytes() == before


def test_dry_run_after_failed_save_raises_refused_when_access_token_has_ended(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=EXPIRED)
    write_backoff(
        credentials,
        {"needs_sign_in": True, "cred_mtime_ns": credentials.stat().st_mtime_ns},
    )
    before = credentials.read_bytes()
    transport = FakeTransport()

    with pytest.raises(SignInError) as raised:
        claude_oauth.read_usage(make_source(tmp_path), NOW, transport=transport, publish=False)

    assert raised.value.kind == "refused"
    assert transport.requests == []
    assert credentials.read_bytes() == before


def test_track_login_with_operator_reset_date_clears_estimate(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=FRESH)
    reset_at = NOW - timedelta(hours=1)
    claude_oauth.login_meta_path(credentials).write_text(
        json.dumps(
            {
                "issued_at": (NOW - timedelta(days=30)).isoformat(),
                "estimated": True,
                "cred_mtime_ns": 1,
                "alerted_at": "2026-01-01T00:00:00+00:00",
            }
        ),
        encoding="utf-8",
    )

    age = claude_oauth.track_login(make_source(tmp_path, login_reset_at=reset_at), NOW)

    assert age is not None
    assert age.issued_at == reset_at
    assert age.estimated is False
    saved = json.loads(claude_oauth.login_meta_path(credentials).read_text(encoding="utf-8"))
    assert saved["issued_at"] == reset_at.isoformat()
    assert saved["estimated"] is False
    assert saved["alerted_at"] is None


def test_track_login_same_date_estimated_record_clears_mark_and_keeps_alerted_at(tmp_path: Path) -> None:
    credentials = write_credentials(tmp_path, expires_at=FRESH)
    reset_at = NOW - timedelta(hours=2)
    alerted_at = "2026-02-03T04:05:06+00:00"
    claude_oauth.login_meta_path(credentials).write_text(
        json.dumps(
            {
                "issued_at": reset_at.isoformat(),
                "estimated": True,
                "cred_mtime_ns": credentials.stat().st_mtime_ns,
                "alerted_at": alerted_at,
            }
        ),
        encoding="utf-8",
    )

    age = claude_oauth.track_login(make_source(tmp_path, login_reset_at=reset_at), NOW)

    assert age is not None
    assert age.issued_at == reset_at
    assert age.estimated is False
    saved = json.loads(claude_oauth.login_meta_path(credentials).read_text(encoding="utf-8"))
    assert saved["estimated"] is False
    assert saved["alerted_at"] == alerted_at
