"""Correlation context shared by every FlowBench component.

Rule: a correlation ID is minted **once**, at ingress, and is only ever
propagated afterwards. For event work the ID is derived deterministically from
``(run_id, event_id)``, so a retry, a redelivery, or a worker restart recomputes
the same value without persisting it. Calls that are not tied to an event get a
fresh random ID and must pass it downstream in the ``X-FlowBench-*`` headers.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, fields
from typing import Any, Final

from structlog.contextvars import (
    bind_contextvars,
    get_contextvars,
    reset_contextvars,
)

#: Fields that every correlated log record should be able to carry. The logger
#: adds the missing ones as ``null`` so the JSON schema stays stable.
CORRELATION_FIELDS: Final[tuple[str, ...]] = (
    "run_id",
    "event_id",
    "execution_id",
    "correlation_id",
    "implementation",
    "attempt",
    "scenario",
    "outcome",
    "duration_ms",
)

#: Contract from D39 plus the two fields needed to correlate a whole attempt.
HEADER_NAMES: Final[dict[str, str]] = {
    "run_id": "X-FlowBench-Run-Id",
    "event_id": "X-FlowBench-Event-Id",
    "execution_id": "X-FlowBench-Execution-Id",
    "correlation_id": "X-FlowBench-Correlation-Id",
    "implementation": "X-FlowBench-Implementation",
    "attempt": "X-FlowBench-Attempt",
    "scenario": "X-FlowBench-Scenario",
}

CORRELATION_HEADER: Final[str] = HEADER_NAMES["correlation_id"]

_INT_FIELDS: Final[frozenset[str]] = frozenset({"attempt"})


def new_correlation_id() -> str:
    """Mint a fresh correlation ID for work that has no ``(run_id, event_id)``."""

    return uuid.uuid4().hex


def derive_correlation_id(run_id: str | None, event_id: str | None) -> str:
    """Return the stable correlation ID for one event.

    Deriving instead of generating is what makes correlation survive retries,
    redeliveries, and worker restarts: every process computes the same value
    from the durable ``(run_id, event_id)`` pair.
    """

    if run_id and event_id:
        return f"{run_id}:{event_id}"
    return new_correlation_id()


def _coerce(name: str, value: Any) -> Any:
    if value is None:
        return None
    if name in _INT_FIELDS:
        try:
            return int(value)
        except (TypeError, ValueError):
            return None
    if name == "duration_ms":
        try:
            return float(value)
        except (TypeError, ValueError):
            return None
    return str(value)


def normalise(values: Mapping[str, Any]) -> dict[str, Any]:
    """Keep only known correlation fields and coerce their types."""

    cleaned: dict[str, Any] = {}
    for name in CORRELATION_FIELDS:
        if name in values:
            coerced = _coerce(name, values[name])
            if coerced is not None:
                cleaned[name] = coerced
    return cleaned


@dataclass(frozen=True)
class CorrelationContext:
    """The correlation fields currently bound to this execution context."""

    run_id: str | None = None
    event_id: str | None = None
    execution_id: str | None = None
    correlation_id: str | None = None
    implementation: str | None = None
    attempt: int | None = None
    scenario: str | None = None
    outcome: str | None = None
    duration_ms: float | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            field.name: getattr(self, field.name)
            for field in fields(self)
            if getattr(self, field.name) is not None
        }

    def headers(self) -> dict[str, str]:
        """Return the ``X-FlowBench-*`` headers for an outbound call."""

        return outbound_headers(self.as_dict())


def _with_correlation(values: Mapping[str, Any]) -> dict[str, Any]:
    cleaned = normalise(values)
    if "correlation_id" not in cleaned:
        cleaned["correlation_id"] = derive_correlation_id(
            cleaned.get("run_id"), cleaned.get("event_id")
        )
    return cleaned


def bind(**values: Any) -> Mapping[str, Any]:
    """Bind correlation fields to the current context and return reset tokens."""

    return bind_contextvars(**_with_correlation(values))


def reset(tokens: Mapping[str, Any]) -> None:
    """Undo a previous :func:`bind`."""

    reset_contextvars(**tokens)


@contextmanager
def correlate(
    *,
    run_id: str | None = None,
    event_id: str | None = None,
    execution_id: str | None = None,
    correlation_id: str | None = None,
    implementation: str | None = None,
    attempt: int | None = None,
    scenario: str | None = None,
    outcome: str | None = None,
    duration_ms: float | None = None,
) -> Iterator[CorrelationContext]:
    """Bind correlation fields for the duration of a block.

    If ``correlation_id`` is omitted it is derived from ``run_id`` + ``event_id``
    when both are present, otherwise a fresh one is minted.
    """

    values = {
        "run_id": run_id,
        "event_id": event_id,
        "execution_id": execution_id,
        "correlation_id": correlation_id,
        "implementation": implementation,
        "attempt": attempt,
        "scenario": scenario,
        "outcome": outcome,
        "duration_ms": duration_ms,
    }
    cleaned = _with_correlation(values)
    tokens = bind_contextvars(**cleaned)
    try:
        yield CorrelationContext(**cleaned)
    finally:
        reset(tokens)


def current() -> dict[str, Any]:
    """Return the correlation fields bound in this context."""

    return normalise(get_contextvars())


#: Fields copied out of a durable ingest receipt on redelivery.
RECEIPT_FIELDS: Final[tuple[str, ...]] = (
    "run_id",
    "event_id",
    "correlation_id",
    "implementation",
    "attempt",
)


def from_receipt(receipt: Mapping[str, Any]) -> dict[str, Any]:
    """Rebuild correlation fields from a durable ingest receipt.

    A stored ``correlation_id`` is authoritative and reused verbatim, including
    an explicit ID that differs from ``<run_id>:<event_id>``. Only a legacy
    receipt with no stored ID falls back to the deterministic derivation.
    """

    values = {name: receipt.get(name) for name in RECEIPT_FIELDS if receipt.get(name) is not None}
    return _with_correlation(values)


def outbound_headers(values: Mapping[str, Any] | None = None) -> dict[str, str]:
    """Build propagation headers from the current (or supplied) context."""

    source = normalise(values) if values is not None else current()
    headers: dict[str, str] = {}
    for name, header in HEADER_NAMES.items():
        value = source.get(name)
        if value is not None:
            headers[header] = str(value)
    return headers


def from_headers(headers: Mapping[str, Any]) -> dict[str, Any]:
    """Read correlation fields out of case-insensitive HTTP headers."""

    lowered = {str(key).lower(): value for key, value in headers.items()}
    values: dict[str, Any] = {}
    for name, header in HEADER_NAMES.items():
        raw = lowered.get(header.lower())
        if raw is not None:
            values[name] = raw
    return normalise(values)
