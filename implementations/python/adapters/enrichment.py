"""Enrichment adapter over the frozen Mockoon contract (task 5.2).

The adapter performs HTTP, parses the response with
:func:`flowbench.contract.parse_enrichment`, and returns a normalized
:class:`~implementations.python.adapters.models.AdapterResult`. It does not
call :func:`~flowbench.contract.qualify` and does not decide whether an
unavailable result should degrade or escalate; those are pipeline concerns
(task 5.3).

Every attempt carries the D39 correlation headers, including an incrementing
``X-FlowBench-Attempt``. That is what makes the frozen attempt-window fault
rules apply identically to the Python implementation and to n8n.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from urllib.parse import quote

import httpx
from flowbench.contract import (
    ContractFieldError,
    EnrichmentResult,
    EnrichmentValidationError,
    normalize_domain,
    parse_enrichment,
)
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

__all__ = ["HttpEnrichmentAdapter"]


class HttpEnrichmentAdapter:
    """One enrichment lookup with bounded retries and a shared deadline."""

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

    async def enrich(
        self,
        domain: str,
        *,
        run_id: str,
        event_id: str,
        implementation: str,
        deadline: Deadline,
        correlation_id: str | None = None,
        attempt_start: int = 1,
        scenario: str | None = None,
    ) -> AdapterResult[EnrichmentResult]:
        """Look up one company domain under the event's shared deadline.

        ``deadline`` is required so a caller cannot accidentally give each
        adapter a fresh ``total_ms`` budget. Create one with
        :meth:`Deadline.from_timeouts` and pass it to both adapters.

        ``attempt_start`` lets a redelivered receipt continue the attempt
        window instead of replaying attempt 1 forever. The caller should pass
        ``(claim.attempt - 1) * policy.max_attempts + 1`` when the worker
        generation advances (task 5.3).
        """

        try:
            normalized = normalize_domain(domain, strip_www=True)
        except ContractFieldError as exc:
            raise ValueError(f"invalid enrichment domain {domain!r}: {exc.message}") from exc
        if attempt_start < 1:
            raise ValueError("attempt_start must be >= 1")

        correlation = correlation_id or derive_correlation_id(run_id, event_id)

        async def send(attempt: int, remaining: float) -> RawAttempt[EnrichmentResult]:
            return await self._attempt(
                normalized,
                attempt_header=attempt_start + attempt - 1,
                remaining=remaining,
                run_id=run_id,
                event_id=event_id,
                implementation=implementation,
                correlation_id=correlation,
                scenario=scenario,
            )

        return await execute_with_retry(
            adapter="enrichment",
            policy=self._policy,
            deadline=deadline,
            seed=f"enrichment:{correlation}",
            send=send,
            sleep=self._sleep,
        )

    async def _attempt(
        self,
        domain: str,
        *,
        attempt_header: int,
        remaining: float,
        run_id: str,
        event_id: str,
        implementation: str,
        correlation_id: str,
        scenario: str | None,
    ) -> RawAttempt[EnrichmentResult]:
        headers = outbound_headers(
            {
                "run_id": run_id,
                "event_id": event_id,
                "implementation": implementation,
                "correlation_id": correlation_id,
                "attempt": attempt_header,
                "scenario": scenario,
            }
        )
        url = f"{self._settings.enrichment_base_url}/enrich/{quote(domain, safe='.-_')}"
        timeout = request_timeout(self._settings.timeouts, remaining)
        cap = per_attempt_timeout(self._settings.timeouts, remaining)
        try:
            async with asyncio.timeout(cap):
                response = await self._client.get(url, headers=headers, timeout=timeout)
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
        return self._interpret(response, requested_domain=domain)

    def _interpret(
        self, response: httpx.Response, *, requested_domain: str
    ) -> RawAttempt[EnrichmentResult]:
        status = response.status_code
        if status == 200:
            try:
                payload = response.json()
            except (ValueError, httpx.DecodingError) as exc:
                return _malformed(status, f"invalid_json: {type(exc).__name__}")
            if not isinstance(payload, dict):
                return _malformed(status, "payload_not_object")
            try:
                enrichment = parse_enrichment(payload)
            except EnrichmentValidationError as exc:
                codes = ",".join(error.code for error in exc.errors)
                return _malformed(status, f"contract_violation:{codes}")
            if enrichment.domain != requested_domain:
                return _malformed(status, f"domain_mismatch:{enrichment.domain}")
            return RawAttempt(
                kind=AttemptKind.SUCCESS,
                value=enrichment,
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


def _malformed(status: int, error: str) -> RawAttempt[EnrichmentResult]:
    return RawAttempt(
        kind=AttemptKind.MALFORMED,
        failure_kind=FailureKind.MALFORMED_RESPONSE,
        status_code=status,
        error=error,
    )
