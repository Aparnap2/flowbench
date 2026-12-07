"""Deterministic retry policy, event deadline, and the shared retry loop.

Design rules frozen by task 5.2 and the review of it:

* **The overall deadline dominates.** One :class:`Deadline` is created per
  event and may be shared by the enrichment and CRM calls (5.3). An attempt is
  never started after the deadline, per-phase timeouts are capped by the
  remaining budget, and a backoff that cannot fit is not slept.
* **Retries are bounded.** ``max_attempts`` caps total attempts; malformed
  enrichment responses have their own smaller bound.
* **Backoff is reproducible.** Jitter is derived from SHA-256 of the stable
  correlation seed and the retry number, never from an unseeded RNG.
* **Classification is explicit.** Transport/transient failures are retried;
  permanent HTTP failures, unauthorised responses, and business rejections
  stop immediately. A CRM ``409`` is interpreted by the CRM adapter as a
  successful business outcome, so it never reaches this loop as a retryable
  failure.
"""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TypeVar

import httpx
from flowbench.config import RetryConfig, TimeoutConfig
from flowbench.logging import get_logger
from structlog.typing import FilteringBoundLogger

from implementations.python.adapters.models import (
    AdapterFailure,
    AdapterResult,
    AttemptKind,
    AttemptTelemetry,
    CallStatus,
    FailureKind,
    RawAttempt,
)

__all__ = [
    "Deadline",
    "RetryPolicy",
    "deterministic_jitter_ms",
    "execute_with_retry",
    "per_attempt_timeout",
    "request_timeout",
    "retry_after_seconds",
]

T = TypeVar("T")

#: httpx rejects a zero timeout; one millisecond is the effective floor.
_MIN_TIMEOUT_SECONDS = 0.001


def _log() -> FilteringBoundLogger:
    """Resolve the logger at call time so a later configuration is honoured."""

    return get_logger("python-adapters")


@dataclass(frozen=True)
class RetryPolicy:
    """Profile-derived retry limits and deterministic backoff."""

    max_attempts: int
    base_delay_ms: int
    multiplier: float
    jitter_ms: int
    max_delay_ms: int
    retry_on_status: frozenset[int]
    retry_on_errors: frozenset[str]
    malformed_max_retries: int
    honor_retry_after: bool
    max_retry_after_seconds: int

    @classmethod
    def from_config(cls, config: RetryConfig) -> RetryPolicy:
        return cls(
            max_attempts=config.max_attempts,
            base_delay_ms=config.base_delay_ms,
            multiplier=config.multiplier,
            jitter_ms=config.jitter_ms,
            max_delay_ms=config.max_delay_ms,
            retry_on_status=frozenset(config.retry_on_status),
            retry_on_errors=frozenset(config.retry_on_errors),
            malformed_max_retries=config.malformed_max_retries,
            honor_retry_after=config.honor_retry_after,
            max_retry_after_seconds=config.max_retry_after_seconds,
        )

    def backoff_ms(self, retry_number: int, *, seed: str) -> float:
        """Delay before retry ``retry_number`` (1 = after the first attempt).

        The exponential component is capped at ``max_delay_ms`` after adding
        deterministic jitter, so every returned delay is within
        ``[base_delay_ms, max_delay_ms]``.
        """

        if retry_number < 1:
            raise ValueError("retry_number must be >= 1")
        exponential = float(self.base_delay_ms) * (self.multiplier ** (retry_number - 1))
        jitter = deterministic_jitter_ms(seed, retry_number, self.jitter_ms)
        return min(float(self.max_delay_ms), exponential + jitter)


def deterministic_jitter_ms(seed: str, retry_number: int, jitter_ms: int) -> float:
    """Map ``(seed, retry_number)`` into ``[0, jitter_ms]`` reproducibly."""

    if jitter_ms <= 0:
        return 0.0
    digest = hashlib.sha256(f"{seed}:{retry_number}".encode()).digest()
    fraction = int.from_bytes(digest[:8], "big") / float(1 << 64)
    return fraction * float(jitter_ms)


def retry_after_seconds(header: str | None, *, now: datetime | None = None) -> float | None:
    """Parse ``Retry-After`` (delta-seconds or HTTP-date) into seconds.

    Returns ``None`` when the header is absent or unparseable. A past date
    becomes ``0``. The caller applies ``max_retry_after_seconds``.
    """

    if header is None:
        return None
    value = header.strip()
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    reference = now or datetime.now(UTC)
    return max(0.0, (parsed - reference).total_seconds())


@dataclass(frozen=True)
class Deadline:
    """One overall processing deadline, expressed on an injectable clock.

    Create one per event and pass it to every adapter call so enrichment and
    CRM share the profile's ``total_ms`` budget. ``clock`` is injectable for
    deterministic tests; production uses :func:`time.monotonic`.
    """

    expires_at: float
    clock: Callable[[], float] = time.monotonic

    @classmethod
    def from_timeouts(
        cls,
        timeouts: TimeoutConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> Deadline:
        return cls(expires_at=clock() + timeouts.total_ms / 1000.0, clock=clock)

    def remaining(self) -> float:
        return max(0.0, self.expires_at - self.clock())

    def expired(self) -> bool:
        return self.expires_at <= self.clock()


def per_attempt_timeout(timeouts: TimeoutConfig, remaining_seconds: float) -> float:
    """Wall-clock cap for one attempt, never exceeding the overall budget.

    The per-attempt cap is the profile's read timeout (the time allowed to
    wait for a response), reduced by whatever remains of the event deadline.
    """

    return max(
        _MIN_TIMEOUT_SECONDS,
        min(timeouts.read_ms / 1000.0, remaining_seconds),
    )


def request_timeout(timeouts: TimeoutConfig, remaining_seconds: float) -> httpx.Timeout:
    """httpx connect/read/write/pool timeouts, each capped by the deadline."""

    connect = max(
        _MIN_TIMEOUT_SECONDS,
        min(timeouts.connect_ms / 1000.0, remaining_seconds),
    )
    read = max(
        _MIN_TIMEOUT_SECONDS,
        min(timeouts.read_ms / 1000.0, remaining_seconds),
    )
    return httpx.Timeout(connect=connect, read=read, write=read, pool=connect)


async def execute_with_retry[T](
    *,
    adapter: str,
    policy: RetryPolicy,
    deadline: Deadline,
    seed: str,
    send: Callable[[int, float], Awaitable[RawAttempt[T]]],
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> AdapterResult[T]:
    """Run ``send`` under the bounded policy and shared deadline.

    ``send`` receives the internal attempt number (1-based) and the remaining
    budget in seconds. It must not retry internally; it performs exactly one
    HTTP exchange and returns one :class:`RawAttempt`.
    """

    attempts: list[AttemptTelemetry] = []
    malformed_count = 0
    attempt = 0

    while True:
        remaining = deadline.remaining()
        if remaining <= 0.0:
            failure = AdapterFailure(
                kind=FailureKind.DEADLINE_EXCEEDED,
                message="event deadline exhausted before the next attempt",
                retryable=True,
            )
            _log_result(adapter, CallStatus.DEADLINE_EXCEEDED, attempts, failure)
            return AdapterResult(
                status=CallStatus.DEADLINE_EXCEEDED,
                value=None,
                failure=failure,
                attempts=tuple(attempts),
                deadline_exceeded=True,
            )

        attempt += 1
        started = deadline.clock()
        try:
            raw = await send(attempt, remaining)
        except Exception as exc:
            _log().exception("adapter.send_failed", adapter=adapter, attempt=attempt)
            raw = RawAttempt(
                kind=AttemptKind.PERMANENT,
                failure_kind=FailureKind.UNEXPECTED,
                error=f"{type(exc).__name__}: {exc}",
            )

        duration_ms = round((deadline.clock() - started) * 1000.0, 3)
        attempts.append(
            AttemptTelemetry(
                attempt=attempt,
                kind=raw.kind,
                duration_ms=duration_ms,
                status_code=raw.status_code,
                failure_kind=raw.failure_kind,
                error=raw.error,
                retry_after_seconds=raw.retry_after_seconds,
            )
        )
        _log().info(
            "adapter.attempt",
            adapter=adapter,
            attempt=attempt,
            attempt_kind=raw.kind.value,
            status_code=raw.status_code,
            duration_ms=duration_ms,
            failure_kind=raw.failure_kind.value if raw.failure_kind else None,
            error=raw.error,
            retry_after_seconds=raw.retry_after_seconds,
            deadline_remaining_ms=round(deadline.remaining() * 1000.0, 3),
        )

        if raw.kind is AttemptKind.SUCCESS:
            assert raw.value is not None
            _log_result(adapter, CallStatus.SUCCESS, attempts, None)
            return AdapterResult(
                status=CallStatus.SUCCESS,
                value=raw.value,
                failure=None,
                attempts=tuple(attempts),
            )

        if raw.kind is AttemptKind.PERMANENT:
            failure = AdapterFailure(
                kind=raw.failure_kind or FailureKind.HTTP_STATUS,
                message=raw.error or "permanent failure",
                status_code=raw.status_code,
                retryable=False,
            )
            _log_result(adapter, CallStatus.PERMANENT_FAILURE, attempts, failure)
            return AdapterResult(
                status=CallStatus.PERMANENT_FAILURE,
                value=None,
                failure=failure,
                attempts=tuple(attempts),
            )

        if raw.kind is AttemptKind.TRANSIENT and not _transport_retryable(policy, raw.failure_kind):
            failure = AdapterFailure(
                kind=raw.failure_kind or FailureKind.HTTP_STATUS,
                message=raw.error or "transport error is not retryable in this profile",
                status_code=raw.status_code,
                retryable=False,
            )
            _log_result(adapter, CallStatus.PERMANENT_FAILURE, attempts, failure)
            return AdapterResult(
                status=CallStatus.PERMANENT_FAILURE,
                value=None,
                failure=failure,
                attempts=tuple(attempts),
            )

        if raw.kind is AttemptKind.MALFORMED:
            malformed_count += 1
            if malformed_count > policy.malformed_max_retries:
                failure = AdapterFailure(
                    kind=FailureKind.MALFORMED_RESPONSE,
                    message=raw.error or "malformed response",
                    status_code=raw.status_code,
                    retryable=False,
                )
                _log_result(adapter, CallStatus.MALFORMED_EXHAUSTED, attempts, failure)
                return AdapterResult(
                    status=CallStatus.MALFORMED_EXHAUSTED,
                    value=None,
                    failure=failure,
                    attempts=tuple(attempts),
                )

        # Transient failure, or a malformed response with a retry left.
        if attempt >= policy.max_attempts:
            failure = AdapterFailure(
                kind=raw.failure_kind or FailureKind.HTTP_STATUS,
                message=raw.error or "retry budget exhausted",
                status_code=raw.status_code,
                retryable=True,
            )
            _log_result(adapter, CallStatus.RETRIES_EXHAUSTED, attempts, failure)
            return AdapterResult(
                status=CallStatus.RETRIES_EXHAUSTED,
                value=None,
                failure=failure,
                attempts=tuple(attempts),
                deadline_exceeded=deadline.expired(),
            )

        delay_ms = policy.backoff_ms(attempt, seed=seed)
        if raw.retry_after_seconds is not None and policy.honor_retry_after:
            capped_ms = (
                min(float(raw.retry_after_seconds), float(policy.max_retry_after_seconds)) * 1000.0
            )
            delay_ms = max(delay_ms, capped_ms)
        delay_seconds = delay_ms / 1000.0

        remaining = deadline.remaining()
        if delay_seconds >= remaining:
            failure = AdapterFailure(
                kind=FailureKind.DEADLINE_EXCEEDED,
                message=(
                    f"retry delay {delay_seconds:.3f}s does not fit in the "
                    f"remaining {remaining:.3f}s"
                ),
                status_code=raw.status_code,
                retryable=True,
            )
            _log_result(adapter, CallStatus.DEADLINE_EXCEEDED, attempts, failure)
            return AdapterResult(
                status=CallStatus.DEADLINE_EXCEEDED,
                value=None,
                failure=failure,
                attempts=tuple(attempts),
                deadline_exceeded=True,
            )

        _log().info(
            "adapter.retry",
            adapter=adapter,
            attempt=attempt,
            next_attempt=attempt + 1,
            delay_ms=round(delay_ms, 3),
        )
        await sleep(delay_seconds)


def _transport_retryable(policy: RetryPolicy, failure_kind: FailureKind | None) -> bool:
    """Consult the profile's ``retry_on_errors`` for transport failures.

    HTTP statuses are classified by the adapter against ``retry_on_status``;
    malformed bodies use their own bound. Only timeout/connection kinds need
    this check.
    """

    if failure_kind is FailureKind.TIMEOUT:
        return "timeout" in policy.retry_on_errors
    if failure_kind is FailureKind.CONNECTION_ERROR:
        return "connection_error" in policy.retry_on_errors
    return True


def _log_result(
    adapter: str,
    status: CallStatus,
    attempts: list[AttemptTelemetry],
    failure: AdapterFailure | None,
) -> None:
    _log().info(
        "adapter.result",
        adapter=adapter,
        result_status=status.value,
        attempt_count=len(attempts),
        failure_kind=failure.kind.value if failure is not None else None,
        failure_message=failure.message if failure is not None else None,
        status_code=failure.status_code if failure is not None else None,
    )
