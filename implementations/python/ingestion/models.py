"""Typed values shared by the ingestion API and its worker.

The HTTP layer, the durable receipt store, and the worker all speak these
values. Keeping them in one module means the route cannot accidentally depend
on business-processing details: a processor only receives a
:class:`ClaimedReceipt` and returns a :class:`ProcessResult`.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Final, Literal, Protocol

from flowbench.contract.models import ContractError

DEFAULT_IMPLEMENTATION: Final[str] = "python"
DEFAULT_WORKER_COUNT: Final[int] = 4
DEFAULT_LEASE_SECONDS: Final[float] = 30.0
DEFAULT_POLL_INTERVAL_SECONDS: Final[float] = 0.25
DEFAULT_MAX_ATTEMPTS: Final[int] = 3
DEFAULT_SIGNAL_QUEUE_SIZE: Final[int] = 64
DEFAULT_HTTP_POOL_SIZE: Final[int] = 8

#: Stable HTTP reason codes for failures that are not contract field errors.
REASON_CONFLICTING_DUPLICATE: Final[str] = "conflicting_duplicate"
REASON_INVALID_JSON: Final[str] = "invalid_json"
REASON_INVALID_PAYLOAD: Final[str] = "invalid_payload"
REASON_MISSING_RUN_ID: Final[str] = "missing_run_id"
REASON_RECEIPT_PERSISTENCE_FAILED: Final[str] = "receipt_persistence_failed"

AcceptOutcome = Literal["accepted", "duplicate", "conflict"]
TerminalStatus = Literal["success", "failed", "escalated"]


class ReceiptStoreError(RuntimeError):
    """The durable receipt could not be read or written."""


class InvalidEventError(ValueError):
    """A payload violated the frozen ``lead-crm/v1`` contract."""

    def __init__(self, errors: tuple[ContractError, ...]) -> None:
        self.errors: tuple[ContractError, ...] = errors
        super().__init__("lead event validation failed")


@dataclass(frozen=True)
class RecoverySweep:
    """Outcome of one startup/recovery sweep of open receipts.

    The sweep never guesses about work it cannot see. It only escalates
    receipts that have already used every allowed worker generation and are
    not currently being processed; everything else it counts so the evidence
    shows why it was left alone.
    """

    escalated: int = 0
    claimable: int = 0
    active_claims: int = 0
    stale_claims: int = 0
    open_total: int = 0

    def __post_init__(self) -> None:
        for name in ("escalated", "claimable", "active_claims", "stale_claims", "open_total"):
            if getattr(self, name) < 0:
                raise ValueError(f"{name} must be >= 0")


@dataclass(frozen=True)
class IngestionSettings:
    """Runtime limits for intake and the bounded worker pool."""

    implementation: str = DEFAULT_IMPLEMENTATION
    worker_count: int = DEFAULT_WORKER_COUNT
    lease_seconds: float = DEFAULT_LEASE_SECONDS
    poll_interval_seconds: float = DEFAULT_POLL_INTERVAL_SECONDS
    max_attempts: int = DEFAULT_MAX_ATTEMPTS
    signal_queue_size: int = DEFAULT_SIGNAL_QUEUE_SIZE
    http_pool_size: int = DEFAULT_HTTP_POOL_SIZE

    def __post_init__(self) -> None:
        if self.worker_count < 1:
            raise ValueError("worker_count must be >= 1")
        if self.lease_seconds <= 0:
            raise ValueError("lease_seconds must be > 0")
        if self.poll_interval_seconds <= 0:
            raise ValueError("poll_interval_seconds must be > 0")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.signal_queue_size < 1:
            raise ValueError("signal_queue_size must be >= 1")
        if self.http_pool_size < 1:
            raise ValueError("http_pool_size must be >= 1")

    @classmethod
    def from_env(cls) -> IngestionSettings:
        """Read overrides from ``FLOWBENCH_INGEST_*`` variables."""

        return cls(
            implementation=os.environ.get(
                "FLOWBENCH_INGEST_IMPLEMENTATION", DEFAULT_IMPLEMENTATION
            ),
            worker_count=_env_int("FLOWBENCH_INGEST_WORKERS", DEFAULT_WORKER_COUNT),
            lease_seconds=_env_float("FLOWBENCH_INGEST_LEASE_SECONDS", DEFAULT_LEASE_SECONDS),
            poll_interval_seconds=_env_float(
                "FLOWBENCH_INGEST_POLL_SECONDS", DEFAULT_POLL_INTERVAL_SECONDS
            ),
            max_attempts=_env_int("FLOWBENCH_INGEST_MAX_ATTEMPTS", DEFAULT_MAX_ATTEMPTS),
            signal_queue_size=_env_int("FLOWBENCH_INGEST_SIGNAL_QUEUE", DEFAULT_SIGNAL_QUEUE_SIZE),
            http_pool_size=_env_int("FLOWBENCH_INGEST_POOL", DEFAULT_HTTP_POOL_SIZE),
        )


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return default if raw is None or not raw.strip() else int(raw)


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    return default if raw is None or not raw.strip() else float(raw)


@dataclass(frozen=True)
class AcceptResult:
    """Outcome of one intake attempt."""

    outcome: AcceptOutcome
    receipt_id: str
    run_id: str
    event_id: str
    correlation_id: str
    payload_hash: str


@dataclass(frozen=True)
class ClaimedReceipt:
    """A receipt whose claim transaction has committed.

    The payload is the canonical event stored at accept time, so a worker can
    process work after an API restart without the original request body.
    """

    run_id: str
    event_id: str
    implementation: str
    correlation_id: str
    attempt: int
    worker_id: str
    claimed_at: datetime
    lease_expires_at: datetime
    payload: Mapping[str, object]


class ProcessResult(StrEnum):
    """What the injected processor decided about one attempt."""

    SUCCESS = "success"
    RETRY = "retry"
    FAILED = "failed"
    ESCALATED = "escalated"


Processor = Callable[[ClaimedReceipt], ProcessResult | None]


class ReceiptStore(Protocol):
    """Operations the service and worker need from durable storage."""

    def accept(
        self,
        *,
        run_id: str,
        event_id: str,
        implementation: str,
        payload_hash: str,
        payload_json: str,
        correlation_id: str,
    ) -> AcceptResult: ...

    def claim(self, *, worker_id: str, lease_seconds: float) -> ClaimedReceipt | None: ...

    def complete(self, claim: ClaimedReceipt, terminal_status: TerminalStatus) -> bool: ...

    def release(self, claim: ClaimedReceipt) -> bool: ...

    def sweep_recovery(self, *, max_attempts: int) -> RecoverySweep: ...

    def open_receipt_count(self, run_id: str | None = None) -> int: ...

    def check(self) -> None: ...
