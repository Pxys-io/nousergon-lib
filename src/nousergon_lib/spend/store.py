"""Keep the monitor's monthly documents and first daily readings in S3."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Protocol, TypedDict, cast

import boto3  # pyright: ignore[reportMissingTypeStubs]
from botocore.exceptions import BotoCoreError, ClientError  # pyright: ignore[reportMissingTypeStubs]

from nousergon_lib import rehearsal
from nousergon_lib.fleet_check_result import decode_record, key_for
from nousergon_lib.spend.models import Document, LastRead, SpendConfig, SpendError
from nousergon_lib.spend.values import code as _code


class _Body(Protocol):
    def read(self) -> bytes: ...


class _Object(TypedDict):
    Body: _Body
    ETag: str


class _Stored(TypedDict):
    ETag: str


class S3Client(Protocol):
    def get_object(self, *, Bucket: str, Key: str) -> _Object: ...
    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str, **condition: str) -> _Stored: ...


class DocumentStore:
    """``<prefix>YYYY-MM.json``. ``load`` notes the version it found and ``save`` replaces only that one,
    so a run that was overtaken fails instead of putting its older figures back."""

    def __init__(self, config: SpendConfig, client: S3Client | None = None) -> None:
        self._check_id = config.check_id
        self._checks_bucket = config.checks_bucket
        self._bucket, _, self._prefix = config.document.removeprefix("s3://").partition("/")
        self._client = client or cast(S3Client, boto3.client("s3"))  # pyright: ignore[reportUnknownMemberType]
        self._condition: dict[str, str] | None = None
        self.check_condition: dict[str, str] | None = {}

    def _read(self, period: str) -> tuple[Document, str] | None:
        try:
            found = self._client.get_object(Bucket=self._bucket, Key=f"{self._prefix}{period}.json")
        except ClientError as exc:
            if _code(exc) == "NoSuchKey":
                return None
            # Without list permission on the prefix, S3 says AccessDenied for an object that is not there.
            raise SpendError(f"S3 answered {_code(exc)}") from exc
        document = Document.model_validate_json(found["Body"].read())
        if (document.period, document.check_id) != (period, self._check_id):
            raise SpendError("it belongs to another month or another check")
        return document, found["ETag"]

    def load(self, now: datetime) -> Document | None:
        """This month's document, or last month's when this month has none. ``None`` when neither exists.
        Anything not understood raises, and then ``save`` refuses to write over it."""
        current = self._read(now.strftime("%Y-%m"))
        last_month = now.date().replace(day=1) - timedelta(days=1)
        previous = None if current else self._read(last_month.strftime("%Y-%m"))
        self._condition = {"IfMatch": current[1]} if current else {"IfNoneMatch": "*"}
        found = current or previous
        return found[0] if found else None

    def day_start(self, line: str, reading: LastRead, *, publish: bool) -> float:
        """Keep the first reading independently of the monthly write. Concurrent runs cannot replace it."""
        day = reading.at.astimezone(timezone.utc).date()
        key = f"{self._prefix}daily/{self._check_id}/{day}/{line}.json"
        if publish:
            def create() -> None:
                self._client.put_object(
                    Bucket=self._bucket, Key=key, Body=reading.model_dump_json().encode(),
                    ContentType="application/json", IfNoneMatch="*",
                )

            try:
                create()
                return reading.mtd_cost_usd
            except (BotoCoreError, ClientError) as exc:
                if not isinstance(exc, ClientError) or _code(exc) != "PreconditionFailed":
                    # A transient failure must not move the baseline. Retry the same conditional
                    # create with the original reading, but still report the failed run.
                    create()
                    raise
        try:
            found = self._client.get_object(Bucket=self._bucket, Key=key)
        except ClientError as exc:
            if not publish and _code(exc) == "NoSuchKey":
                return reading.mtd_cost_usd
            raise
        first = LastRead.model_validate_json(found["Body"].read())
        if first.at.astimezone(timezone.utc).date() != day or first.at > reading.at:
            raise SpendError("the first daily reading has an inconsistent time")
        return first.mtd_cost_usd

    def read_check(self) -> dict[str, object] | None:
        """Read the receipt and fence the next publish against that exact version."""
        self.check_condition = None
        key = rehearsal.namespaced_key(key_for(self._check_id), rehearsal.rehearsal_token())
        try:
            found = self._client.get_object(Bucket=self._checks_bucket, Key=key)
        except ClientError as exc:
            if _code(exc) != "NoSuchKey":
                raise
            self.check_condition = {"IfNoneMatch": "*"}
            return None
        record = decode_record(found["Body"].read(), self._check_id)
        self.check_condition = {"IfMatch": found["ETag"]}
        return record

    def fetch(self, uri: str) -> bytes:
        """The bytes of another job's object, such as a published balance, with this store's client."""
        bucket, _, key = uri.removeprefix("s3://").partition("/")
        try:
            return self._client.get_object(Bucket=bucket, Key=key)["Body"].read()
        except ClientError as exc:
            raise SpendError(f"S3 answered {_code(exc)}") from exc

    def save(self, document: Document) -> None:
        """Replace the version last read or written here. After a failed ``save`` that version is not known."""
        condition, self._condition = self._condition, None
        if condition is None:
            raise SpendError("the stored version is not known")
        try:
            stored = self._client.put_object(Bucket=self._bucket, Key=f"{self._prefix}{document.period}.json",
                                             Body=document.model_dump_json().encode(), ContentType="application/json",
                                             **condition)
        except ClientError as exc:
            raise SpendError(f"S3 answered {_code(exc)}") from exc
        self._condition = {"IfMatch": stored["ETag"]}
