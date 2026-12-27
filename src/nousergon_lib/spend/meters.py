"""Read a line's month-to-date dollars, or a prepaid account's balance."""

from __future__ import annotations

import json
import math
from collections.abc import Callable
from datetime import datetime, timezone
from typing import Annotated, cast

import requests
from krepis.http_retry import request_with_retry
from pydantic import BaseModel, ConfigDict, Field

from nousergon_lib.spend.models import DeepInfraBalanceSource, DeepInfraSource, PublishedBalanceSource, SpendError

DEEPINFRA_USAGE_URL = "https://api.deepinfra.com/payment/usage"
DEEPINFRA_CHECKLIST_URL = "https://api.deepinfra.com/payment/checklist"

#: Reads a secret by its full parameter name.
Secret = Callable[[str], str]


class _Answer(BaseModel):
    model_config = ConfigDict(strict=True)


class _DeepInfraMonth(_Answer):
    period: str
    #: Cents.
    total_cost: Annotated[int, Field(ge=0)]


class _DeepInfraUsage(_Answer):
    months: list[_DeepInfraMonth]


class _DeepInfraChecklist(_Answer):
    #: Dollars, unlike the usage above. Negative is money ready to spend, positive is money owed.
    stripe_balance: float
    #: Dollars used since the latest invoice, not yet taken from ``stripe_balance``.
    recent: float
    suspended: bool


def _get(url: str, key: str, params: dict[str, str] | None = None) -> bytes:
    with requests.Session() as session:
        session.headers["Authorization"] = f"Bearer {key}"
        response = request_with_retry(url, params=params, session=session, label="deepinfra")
    if response.status_code != 200:
        hint = ": the key is refused or lacks the billing:read scope" if response.status_code in (401, 403) else ""
        raise SpendError(f"HTTP {response.status_code}{hint}")
    return response.content


def deepinfra_balance(source: DeepInfraBalanceSource, secret: Secret) -> tuple[float, bool]:
    """Dollars ready to spend, and whether DeepInfra has suspended the account. The usage since the latest
    invoice is taken off the credit, because DeepInfra takes it only when it invoices."""
    answer = _DeepInfraChecklist.model_validate_json(_get(DEEPINFRA_CHECKLIST_URL, secret(source.secret)))
    return round(-answer.stripe_balance - answer.recent, 4), answer.suspended


def deepinfra(source: DeepInfraSource, now: datetime, secret: Secret) -> float:
    """The UTC month's billed dollars so far. A month DeepInfra does not list is an error, not zero."""
    period = now.strftime("%Y.%m")
    content = _get(DEEPINFRA_USAGE_URL, secret(source.secret), {"from": period})
    totals = [
        month.total_cost for month in _DeepInfraUsage.model_validate_json(content).months if month.period == period
    ]
    if len(totals) != 1:
        raise SpendError(f"the answer lists {period} {len(totals)} times")
    return totals[0] / 100


def published_balance(source: PublishedBalanceSource, fetch: Callable[[str], bytes]) -> tuple[float, datetime]:
    """The dollars left and when the publisher read them. Anything else than a number and a time with its
    offset is an error, never zero, and the message names only the field."""
    try:
        found: object = json.loads(fetch(source.document))
    except json.JSONDecodeError as exc:
        raise SpendError("the published balance is not JSON") from exc
    if not isinstance(found, dict):
        raise SpendError("the published balance is not a JSON object")
    fields = cast("dict[str, object]", found)
    usd = fields.get(source.usd_field)
    if isinstance(usd, bool) or not isinstance(usd, (int, float)) or not math.isfinite(usd):
        raise SpendError(f"{source.usd_field} is not a number")
    at = fields.get(source.at_field)
    try:
        when = datetime.fromisoformat(at) if isinstance(at, str) else None
    except ValueError:
        when = None
    if when is None or when.tzinfo is None:
        raise SpendError(f"{source.at_field} is not a time with its offset")
    return float(usd), when.astimezone(timezone.utc)
