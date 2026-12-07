"""CRM adapter over the stateful simulator API (task 5.2).

The adapter writes through ``POST /crm/upsert``; it never touches the CRM
database directly. It retries only transport/transient failures and always
reuses the same business identity (``business_key``, ``event_id``,
``received_at``, ``record``), so a retry after a lost response collapses to
one business effect through the simulator's frozen idempotency rule.

A CRM ``409`` is a **business outcome**, not a transport failure: it is
returned as a :class:`CrmRejection` with :class:`CallStatus.SUCCESS` and is
never retried. The pipeline decides what a stale or conflicting rejection
means.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, cast

import httpx
from flowbench.logging import derive_correlation_id, outbound_headers

from implementations.python.adapters.models import (
    AdapterResult,
    AttemptKind,
    FailureKind,
    RawAttempt,
)
from implementations.python.adapters.retry import (
    Deadline,
    RetryPolicy,
    execute_with_retry,
    per_attempt_timeout,
    request_timeout,
    retry_after_seconds,
)
from implementations.python.adapters.settings import AdapterSettings

__all__ = [
    "CrmAcceptStatus",
    "CrmAcceptance",
    "CrmOutcome",
    "CrmRejectStatus",
    "CrmRejection",
    "CrmUpsert",
    "HttpCrmAdapter",
]

CrmAcceptStatus = Literal["created", "updated", "duplicate"]
CrmRejectStatus = Literal["stale_write", "conflicting_duplicate"]

_ACCEPT_STATUSES: frozenset[str] = frozenset({"created", "updated", "duplicate"})
_REJECT_STATUSES: frozenset[str] = frozenset({"stale_write", "conflicting_duplicate"})


@dataclass(frozen=True)
class CrmUpsert:
    """One business write. The identity fields are reused on every retry."""

    business_key: str
    event_id: str
    received_at: datetime
    record: Mapping[str, Any]

    def __post_init__(self) -> None:
        if not self.business_key.strip():
            raise ValueError("business_key must not be blank")
        if not self.event_id.strip():
            raise ValueError("event_id must not be blank")
        if self.received_at.tzinfo is None or self.received_at.utcoffset() is None:
            raise ValueError("received_at must be timezone-aware")


@dataclass(frozen=True)
class CrmAcceptance:
    """The CRM accepted the write (created, updated, or idempotent duplicate)."""

    status: CrmAcceptStatus
    business_key: str
    event_id: str
    received_at: datetime


@dataclass(frozen=True)
class CrmRejection:
    """The CRM rejected the write for a business reason; no retry."""

    status: CrmRejectStatus
    business_key: str
    accepted_event_id: str
    accepted_received_at: datetime


CrmOutcome = CrmAcceptance | CrmRejection


class HttpCrmAdapter:
    """One CRM upsert with bounded retries and a shared deadline."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        settings: AdapterSettings,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._client = client
        self._settings = settings
        self._policy = RetryPolicy.from_config(settings.retry)
        self._sleep = sleep

    async def upsert(
        self,
        upsert: CrmUpsert,
        *,
        run_id: str,
        implementation: str,
        deadline: Deadline,
        correlation_id: str | None = None,
        attempt_start: int = 1,
        scenario: str | None = None,
    ) -> AdapterResult[CrmOutcome]:
        """Write one CRM record under the event's shared deadline."""

        if attempt_start < 1:
            raise ValueError("attempt_start must be >= 1")

        correlation = correlation_id or derive_correlation_id(run_id, upsert.event_id)

        async def send(attempt: int, remaining: float) -> RawAttempt[CrmOutcome]:
            return await self._attempt(
                upsert,
                attempt_header=attempt_start + attempt - 1,
                remaining=remaining,
                run_id=run_id,
                implementation=implementation,
                correlation_id=correlation,
                scenario=scenario,
            )

        return await execute_with_retry(
            adapter="crm",
            policy=self._policy,
            deadline=deadline,
            seed=f"crm:{correlation}",
            send=send,
            sleep=self._sleep,
        )

    async def _attempt(
        self,
        upsert: CrmUpsert,
        *,
        attempt_header: int,
        remaining: float,
        run_id: str,
        implementation: str,
        correlation_id: str,
        scenario: str | None,
    ) -> RawAttempt[CrmOutcome]:
        headers = outbound_headers(
            {
                "run_id": run_id,
                "event_id": upsert.event_id,
                "implementation": implementation,
                "correlation_id": correlation_id,
                "attempt": attempt_header,
                "scenario": scenario,
            }
        )
        body = {
            "business_key": upsert.business_key,
            "event_id": upsert.event_id,
            "received_at": upsert.received_at.isoformat(),
            "record": dict(upsert.record),
        }
        url = f"{self._settings.crm_base_url}/crm/upsert"
        timeout = request_timeout(self._settings.timeouts, remaining)
        cap = per_attempt_timeout(self._settings.timeouts, remaining)
        try:
            async with asyncio.timeout(cap):
                response = await self._client.post(url, json=body, headers=headers, timeout=timeout)
        except (TimeoutError, httpx.TimeoutException) as exc:
            return RawAttempt(
                kind=AttemptKind.TRANSIENT,
                failure_kind=FailureKind.TIMEOUT,
                error=f"{type(exc).__name__}: {exc}",
            )
        except httpx.TransportError as exc:
            return RawAttempt(
                kind=AttemptKind.TRANSIENT,
                failure_kind=FailureKind.CONNECTION_ERROR,
                error=f"{type(exc).__name__}: {exc}",
            )
        return self._interpret(response)

    def _interpret(self, response: httpx.Response) -> RawAttempt[CrmOutcome]:
        status = response.status_code
        if status == 200:
            payload = _json_object(response)
            if payload is None:
                return _transient_malformed(status, "invalid_json")
            raw_status = payload.get("status")
            if not isinstance(raw_status, str) or raw_status not in _ACCEPT_STATUSES:
                return _transient_malformed(status, f"unexpected_status:{raw_status!r}")
            try:
                acceptance = CrmAcceptance(
                    status=cast(CrmAcceptStatus, raw_status),
                    business_key=_required_str(payload, "business_key"),
                    event_id=_required_str(payload, "event_id"),
                    received_at=_required_datetime(payload, "received_at"),
                )
            except (KeyError, TypeError, ValueError) as exc:
                return _transient_malformed(status, f"invalid_body:{type(exc).__name__}")
            return RawAttempt(
                kind=AttemptKind.SUCCESS,
                value=acceptance,
                status_code=status,
            )

        if status == 409:
            payload = _json_object(response)
            if payload is None:
                return _transient_malformed(status, "invalid_json")
            raw_status = payload.get("error")
            if not isinstance(raw_status, str) or raw_status not in _REJECT_STATUSES:
                return _transient_malformed(status, f"unexpected_error:{raw_status!r}")
            try:
                rejection = CrmRejection(
                    status=cast(CrmRejectStatus, raw_status),
                    business_key=_required_str(payload, "business_key"),
                    accepted_event_id=_required_str(payload, "accepted_event_id"),
                    accepted_received_at=_required_datetime(payload, "accepted_received_at"),
                )
            except (KeyError, TypeError, ValueError) as exc:
                return _transient_malformed(status, f"invalid_body:{type(exc).__name__}")
            return RawAttempt(
                kind=AttemptKind.SUCCESS,
                value=rejection,
                status_code=status,
            )

        if status in self._policy.retry_on_status:
            return RawAttempt(
                kind=AttemptKind.TRANSIENT,
                failure_kind=FailureKind.HTTP_STATUS,
                status_code=status,
                error=f"http_{status}",
                retry_after_seconds=retry_after_seconds(response.headers.get("Retry-After")),
            )
        if status in (401, 403):
            return RawAttempt(
                kind=AttemptKind.PERMANENT,
                failure_kind=FailureKind.UNAUTHORIZED,
                status_code=status,
                error=f"http_{status}",
            )
        failure_kind = (
            FailureKind.INVALID_REQUEST if 400 <= status < 500 else FailureKind.HTTP_STATUS
        )
        return RawAttempt(
            kind=AttemptKind.PERMANENT,
            failure_kind=failure_kind,
            status_code=status,
            error=f"http_{status}",
        )


def _json_object(response: httpx.Response) -> dict[str, Any] | None:
    try:
        payload = response.json()
    except (ValueError, httpx.DecodingError):
        return None
    if not isinstance(payload, dict):
        return None
    return cast(dict[str, Any], payload)


def _required_str(payload: Mapping[str, Any], field: str) -> str:
    value = payload[field]
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty string")
    return value


def _required_datetime(payload: Mapping[str, Any], field: str) -> datetime:
    value = payload[field]
    if not isinstance(value, str):
        raise ValueError(f"{field} must be an ISO timestamp")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"{field} must carry a UTC offset")
    return parsed


def _transient_malformed(status: int, error: str) -> RawAttempt[CrmOutcome]:
    """A malformed CRM body is retryable: the write may or may not have landed.

    Retrying is safe because the request identity is unchanged and the CRM
    collapses a replay to a duplicate. It uses the normal ``max_attempts``
    bound rather than the enrichment-specific malformed budget.
    """

    return RawAttempt(
        kind=AttemptKind.TRANSIENT,
        failure_kind=FailureKind.MALFORMED_RESPONSE,
        status_code=status,
        error=error,
    )
