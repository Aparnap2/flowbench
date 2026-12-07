"""Normalized outcomes and telemetry for the Python HTTP adapters (task 5.2).

An adapter translates one external call (plus its bounded retries) into these
values. It deliberately does **not** know the qualification rule or the
escalation policy: deciding what an unavailable enrichment or a CRM ``409``
means belongs to the workflow pipeline (task 5.3).

Keeping the failure taxonomy here means both adapters report transport,
timeout, malformed-response, and permanent-rejection conditions with the same
vocabulary. The retry loop consumes :class:`AttemptKind`; the pipeline
consumes :class:`CallStatus`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

__all__ = [
    "AdapterFailure",
    "AdapterResult",
    "AttemptKind",
    "AttemptTelemetry",
    "CallStatus",
    "FailureKind",
    "RawAttempt",
]


class AttemptKind(StrEnum):
    """How one HTTP attempt ended, before the retry decision."""

    SUCCESS = "success"
    TRANSIENT = "transient_failure"
    MALFORMED = "malformed_response"
    PERMANENT = "permanent_failure"


class FailureKind(StrEnum):
    """Stable failure taxonomy shared by every adapter."""

    TIMEOUT = "timeout"
    CONNECTION_ERROR = "connection_error"
    HTTP_STATUS = "http_status"
    MALFORMED_RESPONSE = "malformed_response"
    UNAUTHORIZED = "unauthorized"
    INVALID_REQUEST = "invalid_request"
    DEADLINE_EXCEEDED = "deadline_exceeded"
    UNEXPECTED = "unexpected"


class CallStatus(StrEnum):
    """Final outcome of one adapter call after all retry decisions."""

    SUCCESS = "success"
    PERMANENT_FAILURE = "permanent_failure"
    RETRIES_EXHAUSTED = "retries_exhausted"
    MALFORMED_EXHAUSTED = "malformed_exhausted"
    DEADLINE_EXCEEDED = "deadline_exceeded"


@dataclass(frozen=True)
class AttemptTelemetry:
    """Evidence for one attempt. Durations are measured client-side."""

    attempt: int
    kind: AttemptKind
    duration_ms: float
    status_code: int | None = None
    failure_kind: FailureKind | None = None
    error: str | None = None
    retry_after_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValueError("attempt must be >= 1")
        if self.duration_ms < 0:
            raise ValueError("duration_ms must be >= 0")


@dataclass(frozen=True)
class AdapterFailure:
    """Why an adapter call did not produce a usable value."""

    kind: FailureKind
    message: str
    status_code: int | None = None
    retryable: bool = False


@dataclass(frozen=True)
class RawAttempt[T]:
    """One attempt as returned by an adapter's transport+parse step."""

    kind: AttemptKind
    value: T | None = None
    status_code: int | None = None
    failure_kind: FailureKind | None = None
    error: str | None = None
    retry_after_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.kind is AttemptKind.SUCCESS and self.value is None:
            raise ValueError("a successful attempt must carry a value")
        if self.kind is not AttemptKind.SUCCESS and self.failure_kind is None:
            raise ValueError("a failed attempt must carry a failure kind")


@dataclass(frozen=True)
class AdapterResult[T]:
    """Normalized result of one adapter call.

    ``SUCCESS`` with a value means the external exchange completed and was
    interpretable. A CRM business rejection is still a ``SUCCESS``: the
    pipeline decides whether that rejection is expected, stale, or fatal.
    """

    status: CallStatus
    value: T | None
    failure: AdapterFailure | None
    attempts: tuple[AttemptTelemetry, ...]
    deadline_exceeded: bool = False

    def __post_init__(self) -> None:
        if self.status is CallStatus.SUCCESS and self.value is None:
            raise ValueError("a successful result must carry a value")
        if self.status is not CallStatus.SUCCESS and self.failure is None:
            raise ValueError("a non-success result must carry a failure")

    @property
    def completed(self) -> bool:
        """True when the exchange produced a usable (possibly rejected) value."""

        return self.status is CallStatus.SUCCESS and self.value is not None

    @property
    def attempt_count(self) -> int:
        return len(self.attempts)
